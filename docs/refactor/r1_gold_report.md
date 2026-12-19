# R1 Gold — bố trí schema theo tầng và dùng chung TableSpec

## Phạm vi

Schema Gold nằm cạnh transform, theo cách tổ chức của Silver.

```text
procurement/gold/
  core/schema.py     10 bảng atomic, merge keys và date roles
  marts/schema.py    17 bảng phục vụ, column roles và write policy
  schema.py          registry chuyển sang TableSpec
  runner.py          validate, bootstrap, compute, stage và publish
```

[Core](../../src/procurement/gold/core/schema.py) dùng Spark SQL DDL theo bảng, với merge keys và date roles nằm chung khai báo. [Mart](../../src/procurement/gold/marts/schema.py) ghi từng cột kèm role và policy; cấu trúc này cũng đọc được từ BI test không có PySpark. [Registry](../../src/procurement/gold/schema.py) dùng chung [TableSpec](../../src/procurement/spark/table_contract.py) với Silver. Hai JSON schema cũ được thay bằng khai báo runtime trong Python. Các khai báo legacy ngoài registry còn trong [manifest R0](baseline_manifest.json). Format, tên vật lý, thứ tự cột, kiểu, nullability và write strategy giữ đúng baseline. Không có dependency mới.

## Hành vi runtime

- Rebuild kiểm tra cả Core và Mart đã tồn tại trước khi tạo bảng còn thiếu hoặc stage dữ liệu. Drift báo đúng bảng và expected/actual. Quy trình explicit migration dành cho việc sửa drift, thay cho việc tự chỉnh properties khi runner chạy.
- Incremental có work yêu cầu hai tier đã tồn tại và khớp contract. Bảng thiếu báo lỗi yêu cầu rebuild. Watermark, affected keys, business transforms và publication giữ nguyên cơ chế baseline.
- Core giữ format v2, WAP, Parquet/ZSTD và MOR. Mart giữ format v2, WAP, Parquet/ZSTD; 8 facts partition theo tháng của `report_date`, 9 dimensions unpartitioned. Riêng `fact_status_daily` partition theo tháng nhưng incremental thay cả snapshot. Ba dimension static giữ policy giữ nguyên.

## Bằng chứng kiểm thử

| Tiêu chí | Trạng thái và số liệu |
|---|---|
| Pilot `fact_award`, `fact_award_daily`, `dim_date` | PASS trên Iceberg. Bootstrap lặp được, MERGE cập nhật award theo khóa, ghi đè Mart đúng tháng và giữ dữ liệu tháng khác, dimension giữ unpartitioned. |
| Drift Mart chặn trước khi bootstrap Core; incremental thiếu bảng bị chặn | PASS. Iceberg integration và unit test. |
| Metadata catalog thật | PASS. Spark đọc REST và validate 27/27 bảng Gold theo contract mới. |
| Đối chứng fixture có expected values độc lập | PASS. Hai lượt rebuild khớp cả 27 bảng và fixture savings khớp expected values. |
| Đối chứng mẫu dữ liệu thật trong sáu tháng | PASS. 24 kết quả làm mốc từ 01/05 đến 31/10/2026, 164 dòng từ 12 bảng Silver. Khớp schema và 647 dòng đầu ra trên 27 bảng. |
| Fast | PASS. 553 passed, 71 deselected. |
| Spark unit | PASS. 43 đạt trong lượt suite. Test đối chiếu DDL Core đạt khi chạy lại sau khi sửa regex trong assertion. |
| Iceberg integration | PASS cho R1. 10 passed, 2 xfailed theo lỗi đã biết G01 và O01. |
| Ruff, Pyright trên các module production thay đổi và `git diff --check` | PASS. |

Hai lượt dùng cùng snapshot Silver, event window và observation day. Lượt legacy bootstrap từ manifest R0 bằng `CREATE IF NOT EXISTS`. Lượt mới bootstrap từ registry. Hai lượt dùng cùng business transforms. So schema và `EXCEPT ALL` hai chiều trên tất cả cột trừ `release_id`. Mỗi tháng lấy bốn `result_revision` làm mốc và giữ lịch sử liên quan. Các lượt rebuild ghi vào catalog Hadoop cục bộ và PostgreSQL tạm trên loopback.

### Lệnh kiểm chứng

```bash
uv run --locked --no-sync pytest --ignore=tests/unit/spark
uv run --locked --no-sync pytest tests/unit/spark
uv run --locked --no-sync pytest -m integration -rxX tests/unit/spark/r0
PYTHONPATH=src uv run --locked --no-sync python tests/validation/gold_r1_shadow.py \
  --start 2026-05-01 --end 2026-10-31 --results-per-month 4 --bundled-jars
```

Dùng JDK 21 và Iceberg Spark runtime 1.10.0. `R0_ICEBERG_JAR` dùng cho pytest. Khi dùng `--bundled-jars`, Spark nhận Iceberg/Hadoop AWS JAR pin qua submit args. Đặt `GOLD_REPLAY_DATABASE_URL` tới PostgreSQL tạm trên loopback ở port khác với PostgreSQL nguồn.

## Còn mở

- **Chưa chạy** rebuild A/B toàn bộ cửa sổ sáu tháng. Đây là gate riêng trước cutover.
- R3 còn G01 (award scope cũ tồn tại sau correction), O01 (publication nhiều bảng) và dependency coverage. Cần chốt S02/G07 trước khi đổi grain và canonical join.
- [Gold V4 và NSO](gold_v4_readiness_plan.md) vẫn theo kế hoạch sau correctness. Lượt R1 này chỉ chuyển tổ chức schema và cơ chế quản lý bảng. Không ghi namespace hiện tại hay đổi KPI.
