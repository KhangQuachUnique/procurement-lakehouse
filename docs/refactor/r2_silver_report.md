# R2 — Hoàn thiện kiểm tra đầu vào và bảo vệ Silver khi refresh rỗng

## Chính sách đã chốt

Commit Bronze rỗng giữ nguyên dữ liệu Silver ở mọi bảng của slice đó, kể cả batch backfill tháng có cả ngày rỗng và ngày có dữ liệu. Receipt ghi `SKIPPED_EMPTY`, không báo đã publish snapshot. Nếu có receipt đã publish cho phiên bản trước, lưu commit và snapshot đã biết trong metrics của lần skip. Rerun cùng commit và transform version bỏ qua ngày này; commit dữ liệu mới vẫn được lập lịch bình thường. Ngày chưa có commit tiếp tục thuộc nhóm `missing_bronze_dates`.

Guard bảo vệ chạy trước mọi thao tác ghi Iceberg data. Manifest thiếu file hoặc không khớp counts, thiếu cột lineage, hoặc row nằm sai ngày thì batch lỗi. Slice có input nhưng kết quả không còn revision hợp lệ cũng bị chặn trước khi stage. Quy tắc này giữ lại dữ liệu cũ để có thể chẩn đoán. Quy tắc publish WAP nhiều bảng vẫn nằm trong R3.

## Thay đổi

- [Manifest và reader](../../src/procurement/silver/bronze_reader.py) đối chiếu số file trong commit, loại file trùng và bảng ngoài contract, so số dòng theo từng URI và ngày trong Parquet. Spark đặt rõ chính sách fail khi file mất hoặc hỏng. `source_version` vẫn nullable; các cột payload/identity/lineage còn lại bắt buộc cho đầu vào. Cơ chế này kiểm schema/count/date, chưa tính lại SHA-256 toàn bộ object.
- [Runner](../../src/procurement/silver/runner.py) chỉ stage các ngày thực sự có dữ liệu. Mỗi ngày so `raw_input_rows` với số dòng Bronze đã pin, phân loại trước dedup thành valid/quarantine, đo số giữ lại theo selector và ghi lượng dedup vào receipt. Gate trên WAP đối chiếu số valid/quarantine theo ngày và giữ kiểm tra null/duplicate PK hiện hữu. Grain, business keys và ranking của transform không đổi.
- Silver CLI hiển thị số ngày rỗng đã được bảo vệ. Dagster Silver dùng asset observation cho `NO_OP`, giúp lần giữ dữ liệu cũ không bị ghi nhận như một lần materialize mới. Gold runner vẫn theo hành vi hiện tại.
- [Harness replay](../../tests/validation/silver_bronze_replay.py) khoá tập commit trước khi đọc, dùng PostgreSQL nguồn read-only, một PostgreSQL khác bind loopback cho receipt, và warehouse Iceberg tạm. Hỗ trợ chạy lại đúng cửa sổ để đối soát khi chuẩn bị Gold.

## Bằng chứng

| Kiểm tra | Kết quả |
|---|---|
| Fast tests | 553 passed, 71 deselected. Bao gồm Dagster không materialize khi Silver NO_OP |
| Spark unit | 44 passed, 10 deselected, exit 0 |
| Iceberg tích hợp | 8 passed, 2 xfailed, exit 0. Hai xfail thuộc Gold G01/O01. |
| Mixed batch S01 | Ngày rỗng giữ nguyên revision, child, DQ và quarantine; ngày bên cạnh có dữ liệu mới được ghi. Empty-only giữ nguyên snapshot; planner lần sau không lập batch cho cùng commit rỗng. |
| S03 lỗi đầu vào | Test Parquet thực cho sai row count, sai ngày và thiếu cột payload đều chặn. Fixture nonempty có dòng trùng ghi nhận đúng số dedup. |
| Ruff, Pyright phần Silver và `git diff --check` | PASS |

Replay Bronze thật từ 01/05–31/10/2026, ghi vào Iceberg và PostgreSQL sandbox.

| Resource | Ngày publish | Dòng Bronze | Revision hợp lệ | Quarantine | Dedup | Batch khi lập lịch lại |
|---|---:|---:|---:|---:|---:|---:|
| `project` | 184 | 62.428 | 62.427 | 1 | 0 | 0 |
| `bid_opening` | 184 | 56.063 | 56.063 | 0 | 0 | 0 |

Digest commit nguồn của `project` là `7c1dae268edf6a169c1eb95f8af6146413552010080df42363c5b57bd793a972`, của `bid_opening` là `7328d0a0956ea3d245125679b8d41a0ebd26cf1680a83134346b0505a89e08e3`. Hai cửa sổ thực tế này không có commit rỗng. Hành vi giữ dữ liệu được kiểm bằng fixture Iceberg có dữ liệu cũ trong cùng ngày và kiểm receipt `SKIPPED_EMPTY` round-trip trên PostgreSQL tạm. Receipt đó xuất hiện trong tập processed và vắng trong tập published.

Smoke replay từ Bronze ngày 15/10/2026 qua đủ bốn resource còn lại. `khlcnt` giữ 6.641 revision hợp lệ, `notice` 406, `contract_performance` 343 và `contractor_result` 3.224. Cả bốn đối soát đúng counts đầu vào, không có quarantine/dedup và lập lịch lại trả 0 batch. Toàn bộ hai lượt đọc **129.105 dòng Bronze** trong sandbox, với sáu tháng cho hai resource và một ngày cho bốn resource.

Lệnh dùng cho các test cục bộ với JDK 21, Spark 4.0.0, Iceberg Spark runtime 1.10.0. `R0_ICEBERG_JAR` trỏ tới jar pin trong CI.

```bash
uv run --locked --no-sync pytest --ignore=tests/unit/spark
uv run --locked --no-sync pytest tests/unit/spark
uv run --locked --no-sync pytest -m integration -rxX tests/unit/spark/r0
```

Lệnh replay dùng `SILVER_REPLAY_DATABASE_URL` trỏ tới PostgreSQL sandbox khác port với DB nguồn trên loopback. Khi dùng `--bundled-jars`, tải Iceberg và Hadoop AWS/S3A JAR pin qua Spark submit args.

```bash
PYTHONPATH=src uv run --locked --no-sync python tests/validation/silver_bronze_replay.py \
  --resource project --resource bid_opening --start 2026-05-01 --end 2026-10-31 --bundled-jars
```

## Nghiệm thu và chuẩn bị Gold

| Tiêu chí | Trạng thái |
|---|---|
| Không tự động xoá dữ liệu khi refresh rỗng | PASS |
| File/count/schema, phân loại raw và đối soát WAP | PASS ở kiểm thử và phạm vi replay đã ghi ở trên |
| Muốn đổi grain observation/canonical hoặc sửa fan-out S02/G07 | BLOCKED, cần duyệt grain và kiểm tác động join downstream. Silver hiện giữ nguyên scope nghiệp vụ. |
| Gold TableSpec, G01 và O01 | Chưa triển khai. Hai lỗi G01/O01 vẫn là expected failures trong Iceberg suite. |
| Bronze/Silver hiện tại và serving production | Chỉ đọc để replay. PostgreSQL receipt và Iceberg data của kiểm thử ở môi trường tạm. |

Bước Gold đầu tiên là chuyển **Gold TableSpec của R1 còn mở** vào shadow. Đã xác nhận chỉ đọc rằng cả 12 input Silver, 10 Core và 17 Mart vẫn có main snapshot trùng [manifest R0](runtime/runtime_catalog.json) khi nghiệm thu R2. Tập IDs này là đầu vào đối chiếu cho Gold, với việc xác minh refs còn truy cập được lúc bắt đầu. Ưu tiên biến fixture G01 thành PASS với old/new date scope và kiểm publication O01. Đối soát trước/sau theo business key, multiplicity, currency và date role. Chưa lên cutover dựa trên số dòng.
