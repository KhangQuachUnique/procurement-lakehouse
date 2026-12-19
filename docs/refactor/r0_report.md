# Báo cáo Phase R0 — Procurement Lakehouse

**Nghiệm thu tổng thể: BLOCKED.** Inventory catalog vật lý đã PASS sau khi khôi phục kết nối SeaweedFS. Bộ dữ liệu bảo toàn cho replay tích hợp và phê duyệt grain vẫn chờ. G01, S01 và O01 đã tái hiện trên Iceberg 1.10.0 và còn mở.

## Phạm vi và thay đổi

- Nhánh `main`, HEAD ban đầu `f64570d1cc52d28005798c05d777e6ba1cfb3181`, working tree sạch trước khi làm. `git diff f64570d1cc52d28005798c05d777e6ba1cfb3181 HEAD` không có khác biệt. Đã tìm `AGENTS.md` trong workspace và các thư mục cha; không tìm thấy file. Audit DOCX là đầu vào kiểm chứng, master plan là đề xuất các phase. Phạm vi thực thi theo yêu cầu của người dùng và dừng ở R0.
- [Inventory và lineage](table_inventory.md), [manifest baseline](baseline_manifest.json) và [đối chiếu đủ 29 phát hiện](audit_reconciliation.md). Manifest có schema khai báo của 48 bảng active và 11 Core declarations ngoài registry, schema control quan sát qua PostgreSQL, và mapping 17 Superset virtual datasets theo SQL sinh từ source. Power BI phụ thuộc Parquet và semantic model riêng.
- Bốn ADR ở trạng thái Proposed. [Silver observation grain](../decisions/0006-silver-observation-identity.md), [Gold stable keys](../decisions/0007-gold-stable-business-keys.md), [shared TableSpec/migration](../decisions/0008-iceberg-table-contracts-and-migration.md), [release publication](../decisions/0009-iceberg-release-publication.md).
- Thêm [test R0](../../tests/unit/spark/r0/test_r0_iceberg_regressions.py) và [job Spark/Iceberg CI](../../.github/workflows/ci.yml). Ba test đỏ dùng `xfail(strict=True)` bắt riêng lỗi vi phạm tiêu chí đã tái hiện; exception hạ tầng hoặc lỗi setup vẫn làm test fail. Khi defect được sửa, gỡ `xfail` và mở rộng test theo đường production của phase tương ứng.
- Các thay đổi trong working tree chỉ gồm hồ sơ R0, test và CI. Các thao tác ghi Iceberg chạy trên Hadoop warehouse tạm bằng dữ liệu tổng hợp. PostgreSQL được kiểm bằng transaction read-only. Chưa tạo tag, backup dữ liệu PostgreSQL/BI đã deploy hay sửa namespace hiện tại. Hash bundle trong manifest đến từ builder của repo.

## Kiểm tra catalog sau khi khôi phục kết nối

Container `object-storage` trước đó dừng vì Docker không bind được IP Tailscale của host. Sau khi IP xuất hiện, đã chạy `docker compose start object-storage` trên container và volume hiện có. REST Iceberg trả HTTP 200; Trino liệt kê namespace, đọc metadata và dữ liệu theo snapshot. Kiểm tra trên môi trường hiện có chỉ gồm REST GET, Trino SELECT và PostgreSQL read-only.

- Ba namespace chính khớp **48/48 bảng** với contract khai báo. Không thấy thiếu/thừa bảng, drift về schema, partition hoặc các properties DDL đặt. Lưu 420 snapshot lịch sử, 48 refs `main` và 2.378 dòng tổng hợp theo tháng/date role/resource/currency. Lần đọc lại xác nhận snapshot main và contract của 48 bảng chưa đổi. [Metadata vật lý](runtime/runtime_catalog.json) · [Tổng hợp và SQL](runtime/runtime_count_summary.json) · [CSV](runtime/runtime_scope_counts.csv)
- `contract_revision` có **69 revision xuất hiện qua nhiều ngày**, củng cố S02. Không có cặp `(source_date, revision_id)` trùng trong tám bảng revision đã kiểm. Đây là bằng chứng cho ADR-006, chưa phê duyệt grain đích.
- Gold watermark `PUBLISHED` mới nhất khớp 12/12 snapshot Silver hiện tại. So với Bronze current commit, 52 ngày `bid_opening` có receipt Silver `PUBLISHED` cho commit khác và một ngày `contractor_result` có receipt chưa `PUBLISHED`. Chưa thực hiện refresh hoặc đánh giá tác động KPI của 53 ngày. [Đối chiếu control-plane](runtime/runtime_watermark_check.json)

## Bằng chứng kiểm thử

Local dùng Python 3.14.10, PySpark 4.0.0, JDK 21, Iceberg Spark runtime 1.10.0. Workflow mới dùng Python 3.12, JDK 21, lockfile và cùng Spark/Iceberg baseline. Trino quan sát được 476, PostgreSQL 17.11. Job GitHub chưa chạy trong lượt này.

| Kiểm tra | Kết quả |
|---|---|
| Fast suite | PASS. 552 passed, 71 deselected, 42 warnings, exit 0 |
| Spark unit suite | PASS. 44 passed, exit 0. Lần trong sandbox bị 14 fixture errors vì Py4J không bind được loopback; chạy lại ngoài sandbox cho Spark cục bộ đã qua |
| R0 isolated Iceberg | PASS cho 21 DDL Silver bootstrap/rerun và Gold replay. 2 passed, 3 xfailed, exit 0; expected failures là ba P0 còn mở |
| Ba P0 với `--runxfail` trước khi bổ sung test bootstrap/full rebuild | 3 FAIL đúng `BaselineMismatch`, exit 1. Số liệu dưới đây lấy từ các assertion đã chạy |
| Ruff và `git diff --check` | PASS, exit 0 |

| Case | Expected từ fixture | Quan sát |
|---|---|---|
| G01 / TC05 | R1 60M + 40M; R2 sửa lô 1 còn 80M và loại lô 2. Sau thay thế chỉ còn một lô, tổng 80M VND | MERGE tạo 3 dòng: 80M mới, 60M và 40M cũ, tổng 180M. Scratch rebuild overwrite hai lần đều ra đúng một dòng 80M. Fixture P0 chiếu các cột cần cho writer, keys minh họa được lấy theo pattern của Gold hiện hành |
| S01 / TC02 | Refresh committed-empty ngày D xóa ba dòng cũ ở bảng cha, child, DQ và quarantine; ngày khác/resource khác giữ nguyên; receipt có snapshot IDs | Cả bốn bảng vẫn còn ba dòng cũ cho D, dữ liệu ngoài scope vẫn có, status `PUBLISHED`, snapshot map `{}`. Receipt store được mock để đọc payload, stage/publish Silver và state Iceberg là thật |
| O01 / TC13 | Reader thấy cặp cũ hoàn chỉnh hoặc cặp mới hoàn chỉnh khi lỗi ở fast-forward thứ hai | Reader Spark session mới đọc `main` thấy parent release 2 và child release 1. Chỉ inject exception giữa hai lệnh của writer, Iceberg refs là thật. Ca này chưa kiểm Trino pin, PostgreSQL transaction hay lost ACK |
| Gold rebuild repeatability | Cùng 12 Silver snapshots, event window năm 2025, observation day 31/12/2025; cùng dữ liệu đủ 10 Core + 17 Mart, bỏ `release_id`; savings mẫu gói 1 là 50M descriptive và 100M contract | Hai lần production runner đều `PUBLISHED`, 27 keyed multisets bằng nhau. Giá trị 50M từ 1.000M baseline trừ 950M award, 100M từ 1.000M trừ 900M contract. PostgreSQL store được mock. Đây là baseline Gold trên Iceberg địa phương; chưa chạy Bronze→Silver→Gold trên REST/S3 |

Lệnh tái lập ở root sau khi cài extras pin trong lockfile. `R0_ICEBERG_JAR` trỏ đến `iceberg-spark-runtime-4.0_2.13-1.10.0.jar`, cùng artifact trong CI.

```bash
uv sync --locked --python 3.12 --extra dev --extra orchestration --extra spark
uv run --locked --no-sync ruff check src tests
uv run --locked --no-sync pytest --ignore=tests/unit/spark
export JAVA_HOME=/path/to/jdk-21
export SPARK_LOCAL_IP=127.0.0.1
uv run --locked --no-sync pytest tests/unit/spark
export R0_ICEBERG_JAR=/path/to/iceberg-spark-runtime-4.0_2.13-1.10.0.jar
uv run --locked --no-sync pytest -m integration -rxX tests/unit/spark/r0
uv run --locked --no-sync pytest -m integration --runxfail -k 'g01 or s01 or o01' tests/unit/spark/r0
git diff --check
```

## Nghiệm thu và tồn đọng

| Tiêu chí | Trạng thái | Bằng chứng / điều kiện còn thiếu |
|---|---|---|
| Pin HEAD, xác định phạm vi, đối chiếu toàn bộ phát hiện | PASS | Không có diff với commit audit; đối chiếu 29/29. `AGENTS.md` vắng trong cây đã kiểm tra |
| Inventory contract code, grain/keys/date roles/partition/properties/strategies, dependency path | PASS | Inventory + manifest, 48 khai báo và các Core legacy, control/BI mapping; chưa suy ra bảng vật lý từ số khai báo |
| Actual Iceberg schema/field IDs/spec IDs/format/properties, snapshot/refs, counts theo slice | PASS | REST/Trino đọc được 48/48 bảng, đối chiếu metadata với khai báo và đếm cố định theo từng snapshot |
| Baseline replay cục bộ với expected độc lập | PASS | Output rebuild 27 bảng khớp trên input snapshot set cố định của fixture. Ba lỗi P0 có fixture và observed failure |
| Bảo toàn snapshot để replay, backup/BI export và replay tách control DB | BLOCKED | Đã bắt được metadata/IDs và hash bundle source. Còn cần bản export state DB/BI phù hợp, refs được bảo vệ đủ lâu và môi trường replay có control DB riêng. Tạo tag làm thay đổi catalog nên cần scope được duyệt |
| T01 mở rộng CI | PASS | Đã bổ sung workflow và chạy unit + isolated Iceberg cục bộ |
| Chạy workflow trên GitHub và integration stack | BLOCKED | Chưa có kết quả workflow GitHub. Job mới dùng local Hadoop catalog; REST/S3/PostgreSQL/Trino cần test tích hợp riêng |
| Correctness G01/S01/O01 trên code hiện tại | FAIL | Ba test đỏ đúng lỗi; sửa ở R2/R3 sau review, không đánh dấu đã khắc phục |
| Grain/identity và contract migration được duyệt | BLOCKED | Bốn ADR đang Proposed. Cần dữ kiện source về stability của lot ID, notice family, round/late version; chưa đổi semantic |
| Phạm vi dữ liệu và serving | PASS | Chỉ ghi warehouse test tạm; truy vấn PostgreSQL read-only, không chạy maintenance, deploy, cutover hay đổi dependency |

Rollback của R0 là hoàn nguyên các file test/CI/tài liệu nếu cần. Warehouse tạm không phục vụ BI. Dữ liệu kiểm kê tại các snapshot thực tế đã được lưu để đối chiếu lần sau. **Dừng tại R0 để review.**
