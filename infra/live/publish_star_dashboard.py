"""Chuyển Dashboard 27 sang đọc thẳng Gold. Chạy trong container Superset.

Tham số: file JSON {tên dataset: SQL}. Mã biểu đồ, bố cục và đường dẫn giữ nguyên, chỉ đổi SQL
của dataset và nơi bộ lọc lấy danh sách. Mặc định chỉ xem trước, thêm --apply để ghi.
Chạy lại sau khi đã chuyển thì chỉ cập nhật SQL.
"""

import json
import re
import sys

from superset.app import create_app  # pyright: ignore[reportMissingImports]

DASHBOARD, PICKER = 27, "periods"
NOTE = "Đọc trực tiếp fact, dim và mart của Gold"


def main(path, apply):
    with open(path) as f:
        queries = json.load(f)
    with create_app().app_context():
        from superset import db  # pyright: ignore[reportMissingImports]
        from superset.connectors.sqla.models import (  # pyright: ignore[reportMissingImports]
            SqlaTable,
            TableColumn,
        )
        from superset.models.dashboard import Dashboard  # pyright: ignore[reportMissingImports]
        from superset.models.slice import Slice  # pyright: ignore[reportMissingImports]

        board = db.session.query(Dashboard).filter_by(id=DASHBOARD).with_for_update().one()
        tables = {}
        for s in board.slices:
            tables[s.datasource.table_name.split("__")[0]] = s.datasource
        if set(tables) != set(queries) - {PICKER}:
            raise ValueError(f"Dataset inventory changed {set(tables) ^ set(queries)}")
        mine = {s.id for s in board.slices}
        for name, table in tables.items():
            others = db.session.query(Slice).filter_by(datasource_id=table.id).all()
            shared = {s.id for s in others if s.dashboards} - mine
            if shared:
                raise ValueError(f"{name} also serves charts {shared}")
            table.sql, table.description = queries[name], NOTE
            if table.table_name != name:
                # Tên cũ mang mã bản phát hành, nay SQL luôn đọc bản mới nhất.
                table.table_name = name
        # Chart lưu kèm tên dataset để hiển thị.
        for s in board.slices:
            s.datasource_name = s.datasource.table_name
            s.params = s.params.replace("trong dữ liệu từ 2023", "trong dữ liệu từ 09/2022")
        picker = (
            db.session.query(SqlaTable)
            .filter_by(table_name=PICKER, database_id=tables["market_geography"].database_id)
            .one_or_none()
        )
        if picker is None:
            base = tables["market_geography"]
            picker = SqlaTable(
                table_name=PICKER,
                database_id=base.database_id,
                schema=base.schema,
                catalog=base.catalog,
                owners=list(base.owners),
            )
            picker.columns = [
                TableColumn(
                    column_name=c.column_name,
                    verbose_name=c.verbose_name,
                    type=c.type,
                    filterable=True,
                    groupby=True,
                )
                for c in base.columns
                if c.column_name in ("cutoff", "begin_month")
            ]
            db.session.add(picker)
        picker.sql, picker.description = queries[PICKER], NOTE
        db.session.flush()

        position = json.loads(board.position_json)
        columns = {s.id: {c.column_name for c in s.datasource.columns} for s in board.slices}
        by_id = {t.id: t for t in tables.values()}
        metadata = json.loads(board.json_metadata)
        for f in metadata["native_filter_configuration"]:
            target = f["targets"][0]
            column = target["column"]["name"]
            inside = [
                node["meta"]["chartId"]
                for node in position.values()
                if isinstance(node, dict)
                and node.get("type") == "CHART"
                and set(node["parents"]) & set(f["scope"]["rootPath"])
            ]
            excluded = {i for i in f["scope"].get("excluded", []) if i in mine}
            excluded |= {i for i in inside if column not in columns[i]}
            f["scope"]["excluded"] = sorted(excluded & set(inside))
            f["chartsInScope"] = [i for i in inside if i not in excluded]
            if column in ("cutoff", "begin_month"):
                target["datasetId"] = picker.id
            elif target["datasetId"] not in by_id:
                owners = [t for t in by_id.values() if column in {c.column_name for c in t.columns}]
                if len(owners) != 1:
                    raise ValueError(f"Ambiguous filter {column}")
                target["datasetId"] = owners[0].id
            if column == "begin_month":
                # Lựa chọn mặc định mang tháng đầu tiên của dữ liệu trong tên.
                label = re.search(r"Toàn thời gian · từ \d{4}-\d{2}", queries[PICKER])[0]
                f["defaultDataMask"]["extraFormData"]["filters"][0]["val"] = [label]
                f["defaultDataMask"]["filterState"].update(value=[label], label=label)
            print("FILTER", column, target["datasetId"], len(f["chartsInScope"]))
        board.json_metadata = json.dumps(metadata, ensure_ascii=False)
        if apply:
            db.session.commit()
        else:
            db.session.rollback()
        print("APPLIED" if apply else "DRY_RUN", DASHBOARD, len(mine), "charts", len(queries))


if __name__ == "__main__":
    main(sys.argv[1], "--apply" in sys.argv[2:])
