# Đánh giá hiện trạng Procurement Lakehouse

Ngày 17/12/2026 · Phạm vi read-only · HEAD `f64570d1cc52d28005798c05d777e6ba1cfb3181`.

**Tiến độ thực tế:** R1 Silver và Gold đã kiểm chứng tương thích trên shadow. R2 đã xử lý S01 và S03 trong phạm vi kiểm thử, còn S02. R3 đã kiểm chứng G01 bằng fallback rebuild và O01 với reader Trino pin manifest của rebuild. R3 vẫn mở với incremental, publication của Silver, Superset, retention và đối soát quy mô thực. R4–R6 chưa triển khai. Pipeline NSO chưa có code hoặc bảng. Các bản sửa nằm trong working tree, chưa được đưa vào HEAD hay namespace đang phục vụ. [Bàn giao](handoff.md)

## Tài liệu và cách kiểm

- Audit được đính kèm dưới dạng `procurement_lakehouse_audit.docx`. Không tìm thấy bản `.md` được nhắc trong yêu cầu. Đọc nội dung và bảng từ XML của DOCX. Đã tìm `AGENTS.md` trong repo, kể cả thư mục ẩn, và các thư mục cha đến `$HOME`, không thấy file.
- Đọc kế hoạch Silver/Gold, đặc tả Gold V4 và ZIP NSO như tài liệu tham khảo. Áp dụng scope phân tích của yêu cầu trực tiếp. Chính sách Silver giữ dữ liệu khi committed-empty đã được người dùng chốt và thay thế kỳ vọng xóa của TC02 trong kế hoạch cũ. V4 là đích của dashboard. Các prompt nhúng và con số cấu hình trong tài liệu là đề xuất.
- Quét cây cấu hình, CI, migrations, Docker/K3s, Dagster, Power BI, cùng 195 file Python source và 80 file Python test/validation bằng inventory và AST. Đọc theo entry point và lần qua schema, transforms, control, reader/writer và serving. Kiểm các thay đổi tracked và untracked vì diff HEAD riêng không thấy bản sửa mới.
- Lượt này đọc lại metadata REST của 48 bảng ngày 17/12 lúc 15:35 giờ Việt Nam. Cả 48 snapshot ID khớp mốc R0, không có drift ngữ nghĩa về cột, kiểu, nullability, partition hoặc properties được khai báo. Khác biệt ký tự ở kiểu DECIMAL được chuẩn hóa. Trino 476 trả lời query `20261217_083502_00075_2ea87`. Số dòng dưới đây là kết quả đếm tại snapshot đã pin của R0, được dùng lại vì ID khớp.
- Listing REST xác nhận đúng 21 Silver, 10 Core và 17 Mart trong ba namespace chính. Không bảng nào có sort order mặc định với trường sort. Cả 48 bảng không đặt explicit distribution mode, target file size hay ba property retention theo tuổi snapshot/số snapshot/tuổi ref. Cả 27 bảng Gold đặt Parquet/ZSTD. Silver dùng cấu hình mặc định ở hai thuộc tính đó. Đây là metadata, hành vi cleanup thực tế còn phụ thuộc job maintenance.
- Đọc lại cả bảy XLSX từ byte trong ZIP, kiểm nhãn, key, ô số và ô thiếu. Các truy vấn KPI từ lần đánh giá V4 chạy trên chính bộ snapshot này. Các lượt test tương thích và fault injection bên dưới là bằng chứng đã chạy trước phiên báo cáo. [Metadata R0](runtime/runtime_catalog.json) · [Thống kê theo scope](runtime/runtime_scope_counts.csv) · [Bằng chứng KPI và workbook](runtime/gold_v4_readiness_evidence.json)

## Các đường chạy hiện tại

| Tầng | Mã và runtime | Ranh giới đã kiểm |
|---|---|---|
| Bronze VNEPS | `ingestion/`, `metadata/`. PostgreSQL quản lý attempts/leases/current commits, S3 giữ Parquet immutable. `watcher/` và `quality/repair/` có đường điều khiển riêng | Silver giải manifest theo commit hiện hành. Mở thầu theo ngày đăng TBMT ở đường đang vận hành, pilot theo ngày cào nằm ngoài production |
| Silver | `silver/resources/*/schema.py` và `transform.py`, registry, reader, planner, receipts/gate, runner | 21 bảng, 33.298.490 dòng. Partition tháng trên `source_date`, nhưng replace đúng ngày. Working tree dùng TableSpec chung. R2 đối soát raw/file/date và quarantine ở các case đã chạy |
| Gold Core | `gold/source.py` đọc 12 Silver table, `gold/core/` tính current selection, mapping và facts, `gold/control/` lưu watermark/release | 10 bảng, 22.590.400 dòng. 11 khai báo Core cũ không có bảng vật lý. Rebuild thay toàn bảng. Incremental legacy dùng MERGE và map phạm vi ảnh hưởng |
| Gold Mart | `gold/marts/schema.py`, `facts.py`, `dimensions.py`, quality gate | 17 bảng, 5.192.277 dòng. 8 fact tháng, 9 dim unpartitioned. Status là snapshot theo observation day. Gate kiểm PK, bounds và tổng Award/Supplier, chưa đủ kiểm currency/cohort |
| Runtime & serving | Spark 4.0, Iceberg 1.10/v2 và REST/S3 SeaweedFS, PostgreSQL 17, Dagster, Trino 476 và Superset. Power BI PBIP giữ hợp đồng 17 bảng qua Parquet | Superset hiện đọc Mart main. Dagster có E2E và maintenance riêng, schedule E2E mặc định STOPPED trong code. Cần xác nhận owner, schedule/bundle và quyền của môi trường trước cutover |

Nguồn entry points và mapping cột/lineage chi tiết có trong [inventory R0](table_inventory.md) và [manifest DDL](baseline_manifest.json). Hai tài liệu này là mốc trước refactor. Cơ chế TableSpec, empty refresh và publication trong working tree được cập nhật ở bảng dưới.

## Đối chiếu toàn bộ 29 phát hiện audit

Mọi trạng thái cải thiện dưới đây áp dụng cho working tree và bằng chứng shadow tương ứng. HEAD vẫn là baseline audit.

| ID | Trạng thái | Bằng chứng và việc còn mở |
|---|---|---|
| G01 · P0 | PASS shadow, còn mở production | Thay đổi input kết quả/lô/nhà thầu trúng kích hoạt rebuild pin cùng snapshot. Fixture 100M hai lô → 80M một lô chuyển tháng khớp 27 bảng. Còn đo chi phí, parent scope, remove/cancel/relationship và replay thực tế. [G01](r3_g01_award_correction.md) |
| S01 · P0 | PASS theo chính sách đã chốt | `SKIPPED_EMPTY`, snapshot cũ giữ nguyên cả mixed batch. Explicit removal cần tín hiệu riêng. [R2](r2_silver_report.md) |
| O01 · P0 | PASS cho rebuild + Trino pin, còn mở | PostgreSQL chốt manifest 27 refs và receipt trong một transaction. Fault/ACK/rollback đã qua trên Trino. Reader main vẫn tái hiện lỗi, incremental/Silver/Superset chưa chuyển. [O01](r3_o01_release_shadow.md) |
| G02 · P1 | OPEN | NO_OP còn so snapshot map ở incremental. Thiếu fingerprint event/as-of, rule/contract và taxonomy. |
| G03 · P1 | PARTIAL | Fallback pin cùng bộ snapshot khi lỗi scan hoặc đổi award inputs. Chưa có matrix delete-only, overwrite, compaction và unsupported changes. |
| G04 · P1 | OPEN | Seed parent cơ bản có sẵn. Chưa bao phủ child-only cho toàn dependency graph, quan hệ cũ và tháng cũ khi key đổi. |
| S02 · P1 | OPEN | 69 contract revisions qua nhiều ngày. Cần proof uniqueness của observation và canonical parent/child trước thay grain. |
| S03 · P1 | PASS phạm vi R2 | Kiểm manifest, schema, số dòng/file/ngày, cân đối raw/valid/quarantine/dedup và WAP. Kiểm checksum và large replay còn mở. |
| G05 · P1 | OPEN | Verified savings hiện không có quan sát đủ chuẩn. Nhãn descriptive/verified/contract cần tách. |
| G06 · P1 | OPEN | Missing bidder vẫn có fallback 0, actual-open có fallback public date. Cần gộp phase và chứng minh observed/reported theo vòng. |
| G07 · P1 | OPEN | Ranking khác nhau giữa result, opening, package/notice. Chronology, source version và tie mơ hồ cần fixture. |
| Q01 · P1 | PARTIAL | Có PK/date checks và Award–Supplier sum. Thiếu invariant theo currency, disjoint scope, FK và expected metrics độc lập. |
| T01 · P1 | PARTIAL | CI job Spark/Iceberg và local equivalent đã có ở working tree. Chưa có run GitHub đã xác minh và CI end-to-end REST/Postgres/Trino. |
| B01 · P1 | OPEN | Bootstrap Superset còn xóa dashboard và dataset khớp LIKE trước import. Cần versioned bundle, ownership và restore. |
| I01 · P1 | OPEN kiểm vận hành | Dev defaults có trong compose/Trino/Superset. Chưa xác minh profile, quyền và tài khoản đang phục vụ. |
| M01 · P1 | PARTIAL | Nhánh giữ refs cho pilot Gold. Routine expire/orphan chưa bảo vệ active/previous, watermark và recovery trên các tầng. |
| A02 · P1 | PARTIAL | Validate trước ghi, drift fail và fixture thêm cột nullable giữ field ID. Chưa diễn tập migration thực tế và rollback cho toàn bộ stack. |
| B02 · P1 | OPEN | CR10 cũ theo tiền và semantics filter/currency cũ. Cần KPI registry và query tests đúng cohort. |
| A01 · P2 | PASS về quản lý bảng shadow | 21 Silver + 27 Gold active dùng TableSpec. Gold Core/Mart schema ở cạnh transform. |
| A03 · P2 | OPEN | Chưa benchmark để đổi bảng thành view, cũng chưa có lý do để bỏ nguyên tầng Core. |
| A04 · P2 | PARTIAL | Một nguồn schema, key và policy ghi Gold. Dagster, BI và một phần lineage vẫn có cấu hình riêng. |
| O02 · P2 | OPEN | Cần test freshness theo release publish, bao gồm NO_OP, SKIPPED_EMPTY và failure trong Dagster. |
| W01 · P2 | PARTIAL pilot | Replay theo ngày cào của bid_opening đã qua. Watcher/checkpoint live và repair → current commit → receipt chưa đối soát. |
| N01 · P2 | THEO DÕI RIÊNG | Retry/pagination có fail-closed, TLS và giới hạn nguồn giữ scope audit riêng. |
| N02 · P2 | THEO DÕI RIÊNG | Hash toàn file và Bronze uncertain commit chưa có proof stream/retry. |
| D01 · P2 | OPEN | `fact_status_daily` thay cả snapshot. V4 gọi là current/as-of, lịch sử cần contract riêng khi có dữ liệu. |
| D02 · P2 | OPEN | Atomic bidder và đường nhập NSO chưa có. NSO mới được profile bảy workbook. |
| T02 · P2 | PARTIAL | Unit BI bundle, read-only Trino và proof O01 qua dữ liệu thật trên stack tạm. Chưa đối soát chart/filter V4 thật qua Superset. |
| A05 · P3 | PARTIAL | Có inventory/handoff. Tài liệu đưa BI qua Trino/Superset và Power BI legacy chưa hợp nhất thành runbook. |

## Bằng chứng bàn giao

- R1 Silver đã đối soát 2.188.948 dòng KHLCNT. R1 Gold dùng 24 result anchors từ sáu tháng, lấy 164 dòng từ 12 bảng Silver và đối chiếu 647 dòng qua 27 bảng. Các kiểm thử này chưa thay cho replay toàn bộ sáu tháng. [R1 Silver](r1_silver_report.md) · [R1 Gold](r1_gold_report.md)
- R2 có replay các resource theo cửa sổ ghi trong báo cáo. Pilot bid_opening có 243 commit và 73.415 dòng, sinh 59.230 quan sát thay đổi. Dữ liệu ingest ban đầu phủ sáu ngày cào dù notice thuộc sáu tháng. [R2](r2_silver_report.md) · [Pilot bid_opening](bid_opening_crawl_date_pilot.md)
- Lượt hồi quy gần nhất trước báo cáo có 553 fast, 15 unit tập trung Gold và 12 Iceberg integration PASS, 1 XFAIL cho reader main. Pilot Trino xác minh giá trị old/new, lỗi giữa stage, mất ACK, rollback và stale writer. Kết quả này không xác nhận Superset V4 hoặc incremental release khép kín. [O01](r3_o01_release_shadow.md)
- 52 ngày bid_opening có receipt Silver trỏ commit khác Bronze hiện hành và một ngày contractor_result chưa PUBLISHED tại mốc kiểm. Đây là bằng chứng coverage/control, chưa định lượng sai lệch KPI. R0 còn thiếu backup/refs được phê duyệt cho replay, và chưa có xác nhận khóa nghiệp vụ đích. [Watermark](runtime/runtime_watermark_check.json)

[Kiến trúc đích](TARGET_ARCHITECTURE.md) · [Hợp đồng bảng và KPI](TABLE_AND_KPI_CONTRACTS.md) · [Kế hoạch triển khai](REFACTOR_IMPLEMENTATION_PLAN.md) · [Migration và nghiệm thu](MIGRATION_AND_ACCEPTANCE_PLAN.md)
