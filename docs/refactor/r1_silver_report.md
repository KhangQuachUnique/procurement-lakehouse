# R1 — Chuẩn hóa contract Silver

Phạm vi của lượt này là Silver. Bắt đầu với KHLCNT rồi dùng cùng đường kiểm tra cho cả sáu resource. Kết quả R0 và các ADR về grain/identity vẫn là đầu vào cho những phase sửa logic dữ liệu.

## Thay đổi

- [TableSpec](../../src/procurement/spark/table_contract.py) dùng cùng khai báo DDL cho việc tạo bảng và kiểm tra metadata Iceberg. Kiểm columns theo thứ tự, kiểu, nullability, current partition transforms, format version và các properties mà contract quy định. Properties bổ sung của catalog như owner, name mapping và tuning ngoài profile được chấp nhận.
- [Silver registry](../../src/procurement/silver/resources/registry.py) tái sử dụng schema hiện tại của 21 bảng và một profile WAP/MOR chung. [Silver runner](../../src/procurement/silver/runner.py) kiểm tra tất cả bảng đã tồn tại của resource trước khi tạo bảng thiếu hoặc chạy batch. Khi drift, runner báo bảng và giá trị expected/actual. Không có DDL sửa schema tự động. Đường gọi bootstrap cũ vẫn chia sẻ cùng renderer để tương thích với các test và caller sử dụng API đó.
- Trường hợp thêm cột nullable được kiểm thử bằng migration DDL rõ ràng trong warehouse test và xác nhận field IDs cũ còn nguyên. Đây là bằng chứng năng lực tương thích của Iceberg; chưa có migration cần áp dụng cho catalog hiện tại.
- [Công cụ replay](../../tests/validation/silver_contract_replay.py) chỉ đọc snapshot Silver nguồn và ghi vào catalog Hadoop tạm cục bộ. KHLCNT gồm bốn bảng nghiệp vụ và phần dữ liệu `resource='khlcnt'` trong hai bảng governance. Chọn tất cả `source_date` từ 01/05/2026 đến 31/10/2026, ghi/publish qua WAP rồi so multiset hai chiều bằng `EXCEPT ALL`. Cách này kiểm đường contract và write parity, chưa phải replay từ Bronze Parquet và PostgreSQL receipts.

## Bằng chứng

| Kiểm tra | Kết quả |
|---|---|
| Fast suite | 552 passed, 71 deselected, 42 warnings, exit 0 |
| Spark unit suite | 44 passed, 7 deselected, exit 0 |
| Isolated Iceberg | 4 passed, 3 xfailed, exit 0. Ba xfail là G01/S01/O01 từ R0 |
| Ruff, Pyright trên các module thay đổi và `git diff --check` | PASS |
| Contract runtime Silver | 21/21 bảng thực khớp validator mới qua Spark và REST Iceberg, chỉ đọc |
| KHLCNT 6 tháng | PASS. 6/6 bảng khớp multiset, 2.188.948 dòng, exit 0 |

Lệnh tái lập trong repo với Python môi trường cục bộ, JDK 21, PySpark 4.0.0 và Iceberg 1.10.0, cùng jar pin trong CI. Biến `ICEBERG_JARS` trỏ tới Iceberg Spark runtime 4.0/Scala 2.13 và Iceberg AWS bundle, ngăn cách bằng dấu phẩy. `R0_ICEBERG_JAR` trỏ riêng tới Spark runtime JAR.

```bash
export JAVA_HOME=/path/to/jdk-21
export SPARK_LOCAL_IP=127.0.0.1
uv run --locked --no-sync pytest --ignore=tests/unit/spark
uv run --locked --no-sync pytest tests/unit/spark
uv run --locked --no-sync pytest -m integration -rxX tests/unit/spark/r0
uv run --locked --no-sync python tests/validation/silver_contract_replay.py \
  --manifest docs/refactor/runtime/runtime_catalog.json --jars "$ICEBERG_JARS" \
  --start 2026-05-01 --end 2026-10-31
```

## Nghiệm thu và tồn đọng

| Tiêu chí | Trạng thái | Bằng chứng / việc còn mở |
|---|---|---|
| DDL chuẩn hóa, bootstrap lại và kiểm metadata 21 bảng Silver | PASS | DDL test cho toàn registry và validate read-only trên catalog thực |
| Lệch partition chặn trước khi chạy batch hoặc tạo bảng khác | PASS | Test runner KHLCNT trên catalog Iceberg tạm |
| Lệch schema yêu cầu migration rõ ràng, thêm cột nullable giữ field IDs | PASS | Test Iceberg trực tiếp, chạy validate hai lần sau ALTER |
| Parity KHLCNT trên dữ liệu thật sáu tháng | PASS | Xem bảng số liệu snapshot và scope bên dưới |
| Replay Bronze→Silver đầy đủ trong sandbox có PostgreSQL control DB | BLOCKED | Chưa tạo bản replay Bronze đã pin cùng control DB riêng. Test này chỉ là storage replay Silver |
| R1 cho Gold và hợp nhất đường Gold DDL | BLOCKED | Ngoài phạm vi lượt Silver |
| S01 empty refresh | FAIL | Vẫn tái hiện như R0, xử lý ở R2 |
| S02 grain và S03 raw conservation | BLOCKED | Cần chốt grain/identity và đối soát đầu vào Bronze trong R2 |

Mọi thao tác ghi test nằm ở warehouse tạm. Không có write vào namespace hiện tại, thay đổi nghiệp vụ, thay dependency hay triển khai job. Báo cáo này nghiệm thu phần Silver của R1; quyết định grain và sửa correctness thuộc lượt tiếp theo.

### Snapshot và số dòng KHLCNT đã đối chiếu

| Bảng | Snapshot Silver nguồn | Snapshot local test | Số dòng khớp |
|---|---|---|---:|
| `plan_revision` | `3675229737812987655` | `8110717330609396234` | 262.910 |
| `package_revision` | `9197855423406081496` | `4518271398757901282` | 556.432 |
| `package_location` | `2254692868309985497` | `4419466475725012609` | 592.900 |
| `package_lot` | `5010230141949559081` | `574777671936886115` | 776.698 |
| `silver_dq_issues` | `2439589985474208170` | `7484815227891593719` | 8 |
| `silver_quarantine` | `19862934172390874` | `2219062969233504487` | 0 |
