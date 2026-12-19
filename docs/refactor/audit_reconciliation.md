# R0 — Đối chiếu 29 phát hiện audit

Báo cáo DOCX ngày 16/12/2026 và kế hoạch ngày 17/12/2026 được dùng làm nguồn đối chiếu. HEAD ban đầu trùng commit audit nên không có diff code giữa hai baseline. Tất cả ghi nhận về rủi ro ở runtime bên dưới cần bằng chứng đúng môi trường. Cột phase là kế hoạch, chưa triển khai. Đường dẫn được viết tương đối từ `src/procurement/` trừ các path bắt đầu bằng `infra/`, `tests/` hoặc là tên file root.

| ID | Kết quả đối chiếu tại HEAD | Còn mở / phase |
|---|---|---|
| G01 P0 | FAIL dữ liệu tái hiện. `gold/core/{award,competition,savings}.py` tạo key gắn revision/scope; `spark/iceberg_writer.py:merge_into_table` không có delete. Iceberg test cho 180M VND thay vì 80M | R3, stable keys + parent replacement; end-to-end mọi Fact |
| S01 P0 | R0 tái hiện receipt `PUBLISHED` dù batch rỗng không stage. Chính sách R2 đã chốt giữ dữ liệu cũ, ghi `SKIPPED_EMPTY` và chỉ stage ngày có dữ liệu. Mixed-batch và rerun qua Iceberg PASS | Gold cần phân biệt ngày được publish với ngày Silver giữ dữ liệu cũ |
| O01 P0 | FAIL tính cô lập tái hiện. `spark/iceberg_writer.py:publish_wap_branch` tuần tự và `gold/runner.py` publish Core trước Mart gate; reader thấy parent mới/child cũ | R3, manifest pointer và Trino reader pin |
| G02 P1 | Xác nhận code. `gold/runner.py:run_spark_gold_incremental` NO_OP khi snapshot maps bằng nhau dù store đọc cả event và observation date | R3, test thay event/rule/as-of với cùng snapshots |
| G03 P1 | Xác nhận đường append scan của `gold/source.py`; Silver DELETE + APPEND. Runner có fallback khi scan/scope ném lỗi; change chỉ xóa và before image cần coverage | R3, test delete-only/overwrite/compact/expired |
| G04 P1 | Xác nhận ở `gold/runner.py:_filter_silver_views_to_affected`; không seed trực tiếp từ child hoặc location dù input scan một số bảng đó. Có thêm seed contract và performance; tháng cũ dựa key delta match | R3, test child-only, moved relationships, cũ/mới |
| S02 P1 | Dedup batch và gate scoped ngày trong `silver/resources/khlcnt/transform.py` và `silver/quality/gate.py`. Snapshot thực tế có 69 `revision_id` của `contract_revision` xuất hiện ở nhiều ngày; cả tám bảng revision được kiểm có 0 cặp trùng `(source_date, revision_id)` | R2, so backfill/daily với repeated observations và kiểm join child/canonical |
| S03 P1 | R0 xác nhận reader điền cột thiếu và gate chỉ kiểm nonzero. R2 kiểm manifest, Parquet theo file/ngày, cột bắt buộc, counts raw/valid/quarantine/dedup và WAP. Replay với PostgreSQL tách biệt đã qua cả sáu resource ở các cửa sổ ghi trong báo cáo | S02 về grain và S03 checksum object nằm ngoài bằng chứng R2 |
| Q01 P1 | Xác nhận `gold/quality/gate.py` có PK/date bounds và đối soát amount Award/Supplier; đối soát SUM không chia currency | R3/R4, FK, currency, grain và independent checks |
| G05 P1 | Xác nhận `gold/core/savings.py` verified luôn NULL/false; `bi/superset_dashboard.py` hiển thị descriptive difference như tiết kiệm | R4, review KPI/labels/phạm vi tiền |
| G06 P1 | Xác nhận `gold/core/competition.py`: missing bidders fallback 0; submission grouping và tiền thiếu currency cần kiểm theo scope; date fallback public | R4, known/unknown, bidder identity và currency |
| G07 P1 | Xác nhận ranking khác nhau trong `gold/core/selection.py` và `competition.py`; revision hash làm tie-break deterministic, nguồn chưa chứng minh đúng ngữ nghĩa version | R2/R4, fixtures late-arrival/conflict |
| B02 P1 | Xác nhận savings chia amount cho 1e9 có currency trong dataset; CR10 lọc VND/single recipient và xuất coverage. Chart filter semantics cần test Trino/Superset | R4/R5, KPI registry và fixtures multi-currency |
| D01 P2 | Xác nhận `gold/marts/facts.py` đặt report_date bằng observation day; `gold/runner.py` overwrite toàn status | R4, quyết định current/status history và label |
| D02 P2 | Xác nhận `fact_supplier_daily` theo recipient scope, Gold không đọc `opening_lot_submission`; chưa thấy pipeline kinh tế NSO trong repo | R4 xem bidder grain; NSO tách đề xuất |
| I01 P1 | Xác nhận dev defaults trong `compose.yaml`, `infra/trino/entrypoint.sh` và `infra/superset/superset_config.py`; trạng thái exposure/quyền môi trường chưa kiểm | R5 liên quan cấu hình và quyền vận hành |
| M01 P1 | Xác nhận `spark/maintenance.py` có defaults expire/orphan cleanup; runner pin snapshots nhưng chưa có protection theo release/watermark | R3, retention/replay/maintenance concurrency |
| B01 P1 | Xác nhận `infra/superset/bootstrap.py` có bước xóa dashboard và datasets khớp LIKE trước import và commit riêng | R5, owner scope và rollback import |
| O02 P2 | Xác nhận `orchestration/spark_lakehouse.py` emit asset materializations theo result/summary kể cả đường NO_OP E2E; schedule mặc định STOPPED | R5, chứng minh freshness theo publish |
| W01 P2 | Xác nhận `watcher/store.py` dùng SQLite và `quality/repair/executor.py` còn publish manifest theo storage path; chưa chạy repair→current commit→receipt | Theo dõi riêng, W01 vẫn mở |
| N01 P2 | Xác nhận `ingestion/engine/pagination.py` fail-closed với page/total/identity và cap; source TLS context đặt SECLEVEL=1 | Theo dõi riêng, không đổi ingestion |
| N02 P2 | Xác nhận `ingestion/service.py` hash bằng `read()` toàn file, fail attempt khi exception; `metadata/service.py` chặn chuyển attempt đã publish sang failed | Theo dõi riêng, cần lost ACK/retry fixture |
| A01 P2 | Xác nhận `SPARK_RESOURCES` DDL strings, Core JSON legacy, Mart JSON roles; hai renderer và inference partition | Inventory R0 xong theo source; R1 TableSpec |
| A02 P1 | Xác nhận `CREATE IF NOT EXISTS` không validate schema và Core enforce riêng MOR. PostgreSQL controls tự bootstrap. Metadata hiện tại không cho thấy drift trên 48 bảng ở các trường đã đối chiếu | R1, validate + migration compatible |
| A03 P2 | Xác nhận rebuild có skip Core, incremental cần Core. Chưa có benchmark để ra quyết định materialization | R4, đo workload/chi phí và correctness |
| A04 P2 | Xác nhận lists riêng trong Gold runner, schema, Dagster và BI. Một số Dagster deps lệch tính toán, ghi trong inventory | R1 registry/lineage; R5 vận hành |
| T01 P1 | Baseline CI bỏ Spark. R0 bổ sung Spark unit + isolated Iceberg job với versions pinned; chạy tương đương cục bộ | Workflow run trên GitHub và REST/S3/Postgres/Trino integration còn mở |
| T02 P2 | `tests/unit/bi/test_superset_dashboard.py` phủ contract bundle/filter/SQL references; chưa có query Trino/Superset runtime dùng Iceberg thật | R5, smoke query/chart và expected KPIs |
| A05 P3 | README/ADR cũ còn theo kiểu Gold Power BI/DuckDB, Superset đã có profile; inventory ghi cả hai đường tiêu thụ và code hiện tại | Cập nhật tài liệu vận hành ở R5 sau khi chốt serving |
