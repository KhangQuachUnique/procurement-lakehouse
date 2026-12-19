# R0 — Inventory Silver và Gold

Baseline `f64570d1cc52d28005798c05d777e6ba1cfb3181`. Đã đối chiếu **48 khai báo Iceberg với 48 bảng vật lý** gồm 19 bảng nghiệp vụ Silver, 2 bảng governance Silver, 10 bảng Gold Core và 17 bảng Gold Mart. [Manifest](baseline_manifest.json) lưu cột theo thứ tự khai báo, kiểu, ràng buộc `NOT NULL` nếu có, roles trong Mart JSON, parser nguồn, profiles, keys runner sử dụng, lineage Dagster và SQL dependencies Superset. Các grain mô tả cách code xử lý dữ liệu. Đã kiểm tra uniqueness thực tế của tám bảng revision Silver, ghi ở phần cuối.

## Kiến trúc đang chạy theo code

```mermaid
flowchart LR
    A[MuSamCong ingestion] --> B[Bronze Parquet theo attempt trên SeaweedFS]
    A --> P[PostgreSQL bronze_meta, current commit và lease]
    B --> S[Silver Spark]
    P --> S
    S --> I[Iceberg REST: Silver theo source_date]
    S --> R[PostgreSQL Silver receipts]
    I --> G[Gold Spark: pin riêng từng main snapshot]
    G --> C[Gold Core Iceberg]
    C --> M[Gold Mart Iceberg]
    G --> W[PostgreSQL Gold watermarks]
    M --> T[Trino Iceberg]
    T --> U[Superset V4]
    M -. Parquet theo hợp đồng Gold .-> V[Power BI PBIP]
```

- Bronze publish immutable attempt files qua current commit trên PostgreSQL. Silver chỉ chọn commit hiện hành, pin danh sách Parquet/S3A theo bảng vật lý Bronze, rồi chuyển JSON bằng parser từng resource. Bốn trường provenance quan trọng là `source_date`, `ingested_at`, `run_id`, `content_hash`. `source_date` là ngày quan sát ở Bronze, tách với ngày sự kiện.
- `silver` hỗ trợ incremental, daily và monthly backfill. Planner so `commit_id + transform_version` với receipt `PUBLISHED`, lập batch ID deterministic và báo ngày thiếu Bronze riêng. Normal path là read → transform → rules → stage → post-load gate → publish → receipt. Nhánh committed-empty thoát trước stage.
- `gold` hỗ trợ rebuild, incremental và maintenance theo CLI. Rebuild chạy base dimensions → latest/matching → business dims → demand/notice/award/savings/duration/competition → Core → Marts → gate → publish. `--skip-core-persist` áp dụng cho rebuild, giữ core ở temp views. Incremental so watermark, quét delta, mở rộng affected keys và tính các tháng; fallback rebuild ở một số lỗi snapshot/scan/scope. Gold dùng `event_start/end` cho KPI và `observation_day` cho trạng thái/as-of, session timezone Asia/Ho_Chi_Minh.
- Dagster dùng daily asset partitions và các job `lakehouse_transform_job`, `lakehouse_daily_e2e_job`, maintenance riêng. Partition Dagster và partition transform Iceberg có mục đích riêng. E2E schedule mặc định STOPPED. Contract performance có luồng pilot riêng; Gold vẫn mở hai bảng contract/performance và dùng trong Savings/Duration. Bronze repairs/watcher còn đường legacy; xem W01.
- Maintenance thực hiện rewrite data/delete files, expire snapshots và orphan cleanup tùy scope/flags; đối chiếu refs đang phục vụ và watermark trước khi áp dụng retention. Chỉ chạy scoped read trong R0. PostgreSQL receipts/watermark do runner tự tạo; Bronze schema do Alembic quản lý.
- Superset tạo 17 virtual datasets qua Trino và filter Jinja, phục vụ sáu tab. SQL hiện trỏ Mart `main` qua tên catalog/schema. Power BI PBIP tải 17 bảng qua Parquet cục bộ từ tham số `DataRoot` và kiểm schema trong M; `relationships.tmdl` là lineage semantic model riêng. Mũi tên đứt mô tả phụ thuộc hợp đồng file của Power BI; đường export/thời điểm deploy chưa được xác minh ở runtime.

Nguồn trong repo gồm [Bronze migration](../../migrations/versions/0001_bronze_core.py), [Silver planner](../../src/procurement/silver/control/planner.py), [Silver reader](../../src/procurement/silver/bronze_reader.py), [Silver runner](../../src/procurement/silver/runner.py), [Gold CLI](../../src/procurement/gold/cli.py), [Gold source](../../src/procurement/gold/source.py), [Gold runner](../../src/procurement/gold/runner.py), [Dagster assets](../../src/procurement/orchestration/spark_lakehouse.py), [Dagster definitions](../../src/procurement/orchestration/definitions.py), [maintenance](../../src/procurement/spark/maintenance.py), [BI bundle](../../src/procurement/bi/superset_dashboard.py) và [Power BI M](../../PowerBI/ProcurementDashboard/ProcurementDashboard.SemanticModel/definition/expressions.tmdl).

## Partition, properties và chiến lược ghi

| Nhóm theo namespace mặc định | Partition khai báo | Iceberg properties đặt qua code | Ghi hiện tại |
|---|---|---|---|
| `lake.silver_spark` | `months(source_date)` cho cả 21 bảng | format v2; WAP; delete/update/merge MOR. File format/codec không đặt trong DDL Silver | WAP branch; DELETE theo chính xác danh sách `source_date`; governance thêm `resource`; APPEND candidate; kiểm tra theo ngày rồi fast-forward từng bảng |
| `lake.gold_spark_core` | Unpartitioned | format v2; WAP; Parquet/ZSTD; delete/update/merge MOR, runner có nhánh enforce trên bảng tồn tại | Rebuild overwrite toàn bảng trên branch; incremental MERGE null-safe theo `CORE_MERGE_KEYS` với UPDATE/INSERT, rồi fast-forward. Phạm vi UPDATE phụ thuộc output affected keys |
| `lake.gold_spark` | 8 fact `months(report_date)`; 9 dim unpartitioned | format v2; WAP; Parquet/ZSTD. DDL không ghi delete/update/merge mode | Rebuild overwrite toàn bộ. Incremental overwrite có predicate tháng cũ/mới đã suy ra và có thể thêm NULL date cho 7 facts; `fact_status_daily` overwrite toàn bảng. 6 dim được union/replace hoặc tính lại, 3 dim giữ nguyên theo runner |
| `silver_spark_meta.receipts` | PostgreSQL | PK `(namespace, resource, source_date)` | Upsert trạng thái theo slice, pin `input_commit_id`, `transform_version`, `batch_id`, map snapshot output và metrics; có thể ghi đè receipt cũ khi retry |
| `gold_spark_meta.runs` | PostgreSQL | PK `run_id` | Upsert trạng thái/metrics qua vòng đời run; incremental lấy bản mới nhất `PUBLISHED` theo Gold/Silver namespace. Lưu snapshot đầu vào, phạm vi event, ngày quan sát và counts. Thiếu output refs để phục hồi cả release |

Hai đường bootstrap Iceberg dùng `CREATE TABLE IF NOT EXISTS`. Chưa có schema validation/migration trước ghi. Silver PK trong registry là cột của gate cho bảng revision chính trong ngày chạy; các ID child bên dưới là logical ID, không có PK/FK toàn catalog. Gold Mart PK là role/gate; Gold Core dùng merge key. Nguồn gồm [Iceberg writer](../../src/procurement/spark/iceberg_writer.py), [Gold DDL](../../src/procurement/gold/schema.py), [Silver receipt](../../src/procurement/silver/control/receipts.py), [Gold watermark](../../src/procurement/gold/control/watermarks.py) và [Silver gate](../../src/procurement/silver/quality/gate.py).

Authority Bronze upstream có `partitions` (current commit theo source/resource/date), `attempts`, `attempt_pages`, `partition_leases` (lease generation/owner/expiry), `commits` (attempt và record_count), `commit_files` (table/key/rows/hash) và `errors`. Silver resolver JOIN trực tiếp `partitions → commits → commit_files`. Đã kiểm qua `information_schema` cho ba bảng đọc trực tiếp và hai control tables Silver/Gold.

## Silver — bảng, identity và xử lý

| Resource / Bronze inputs | Parser / hành vi |
|---|---|
| project / `project_detail` | `PROJECT_PAYLOAD_SCHEMA`; DTO/top-level fallback; chuẩn hóa tiền theo unit và tách địa bàn |
| khlcnt / `khlcnt_plan_detail`, `khlcnt_bid_package_detail` | `PLAN_PAYLOAD_SCHEMA`, `PACKAGE_PAYLOAD_SCHEMA`; plan/package riêng, normalize tiền/date, explode location/lot theo thứ tự |
| notice / `notify_contractor_standard_detail`, `notify_contractor_vk_adb_detail`, `notify_contractor_reoffer_detail` | `NOTICE_PAYLOAD_SCHEMA`; route 3 family, normalize package/round dates, split lots/locations/reoffer submissions, union theo schema |
| contract_performance / `contract_detail`, `contract_performance_detail` | `CONTRACT_PAYLOAD_SCHEMA`, `PERFORMANCE_PAYLOAD_SCHEMA`; signed/effective và planned/actual/adjusted dates, join nghiệp vụ theo contract code |
| contractor_result / `contractor_result_detail` | `RESULT_PAYLOAD_SCHEMA`; normalize kết quả, lot, nhà thầu/member, tiền và trạng thái; aggregate child có điều kiện lên revision |
| bid_opening / `bid_opening_detail` | `BID_OPENING_PAYLOAD_SCHEMA`; nhận diện shape LĐT/KHAC/ADB/hủy, tách phase/submission/lot, giữ raw và cờ DQ khi yếu tố mơ hồ |

`revision_id` thường là hash từ entity, source version (có fallback tùy resource), content hash và transform version. Dedup chọn trong batch. Với backfill theo tháng, một revision xuất hiện ở hai ngày có thể chỉ còn một quan sát; với daily riêng từng ngày, hai dòng có thể được giữ. Child thường mang `revision_id` và `source_date`; join Gold hiện có nhiều điểm dùng `revision_id` đơn. [Registry](../../src/procurement/silver/resources/registry.py) và [đề xuất grain](../decisions/0006-silver-observation-identity.md).

| Bảng | Grain và key hiện tại | Parent/identity và nguồn downstream |
|---|---|---|
| project_revision | revision dự án; `revision_id` | `entity_id` theo UUID nguồn; project_location; không thuộc Gold input runtime |
| project_location | phần tử địa bàn của revision; `location_id` | project_revision; Dagster khai báo downstream Gold bridge, Gold source hiện không đọc |
| plan_revision | revision kế hoạch; `revision_id` | `entity_id` theo UUID plan; plan/package logic ở Gold selection và base |
| package_revision | revision gói; `revision_id` | `entity_id` theo UUID package; FK nguồn `plan_id`; child và Gold selection/base |
| package_location | địa bàn của revision gói; `location_id` | package_revision; geography rollup/dim/bridge Gold |
| package_lot | lô của revision gói; `lot_id` | package_revision, source lot ID/no và ordinal; Gold source không đọc |
| notice_revision | revision thông báo; `revision_id` | `entity_id` theo `notifyNo` / `reofferNo`; Gold chọn theo family và notice no/entity |
| notice_lot | lô của notice revision; `lot_id` | notice_revision; Gold source không đọc |
| notice_location | phần tử địa bàn của notice revision; `location_id` | notice_revision, danh sách nguồn + ordinal; Gold geography rollup |
| notice_reoffer_submission | phần tử chào lại của notice revision; `submission_row_id` | notice_revision, nguồn/ordinal và submission ID nullable; Gold source không đọc |
| contract_revision | revision hợp đồng; `revision_id` | `entity_id` theo `contract_code`; liên hệ notice/result; Gold Savings/Duration |
| contract_performance_revision | revision bản đánh giá thực hiện; `revision_id` | `entity_id` theo UUID evaluation; `contract_code` nối contract; Gold Duration |
| result_revision | revision kết quả; `revision_id` | `entity_id` theo result UUID; `bid_id`/package no/notice no để match; Gold selection/base |
| award_lot | lô kết quả theo revision; `award_lot_id` | result_revision, source lot/lot no; Core scope, Award, base currency |
| award_contractor | dòng nhà thầu/member theo result revision và scope; `award_contractor_id` | result_revision, `award_lot_id` nullable cho cấp gói; Gold award winners/party |
| opening_revision | revision mở thầu; `revision_id` | `entity_id` theo `notify_no`; Gold Competition/Duration |
| opening_phase | phase của revision; `phase_id` | opening_revision + phase label; Gold source không đọc |
| opening_submission | hồ sơ theo revision/phase; `submission_id` | opening_revision, `phase_id`, source submission + fallback theo shape; Competition |
| opening_lot_submission | hồ sơ ở cấp lô theo phase; `lot_submission_id` | opening_revision/phase; submission link có thể thiếu khi match không duy nhất; Gold source không đọc |
| silver_dq_issues | một issue rule trên revision/field; `issue_id` | hash resource, table, revision, field, code; khai báo shared, audit/observability |
| silver_quarantine | một input không hợp lệ theo quy tắc hash resource; `quarantine_id` | ngày, source table, source ID/hash, reason và payload; khai báo shared, gate |

Tham chiếu ID cụ thể trong [resource schemas và transforms](../../src/procurement/silver/resources). R0 giữ nguyên layout; R1 đề xuất chuyển DDL từng resource sang TableSpec cùng contract. R2 cần dữ kiện nguồn để chốt scope của identity, uniqueness và FK, đặc biệt ở notice family, vòng mở, ordinal và mã lô.

## Gold Core — grain và dependency tính toán

Latest selection hiện khác theo nguồn. Package ưu tiên `ingested_at → public_date → revision_id`; plan ưu tiên `public_date → revision_id`; notice ưu tiên numeric version, published/public date, revision; result ưu tiên numeric version, ingest/public date, revision; opening ưu tiên public date/revision trong nhóm notify no/entity. Matching có bước ID tham chiếu và fallback theo package/notice no. Core fact thêm cờ eligibility, sự kiện và trạng thái; Marts dùng cờ để giữ cohort/mẫu. Nguồn gồm [selection](../../src/procurement/gold/core/selection.py) và [core transforms](../../src/procurement/gold/core).

| Bảng | Grain / merge key | Input logic chính và xử lý |
|---|---|---|
| dim_package | package match (có unresolved); `package_key` | latest package, notice/result package matching; prefix `PKG:` hoặc unresolved |
| dim_scope | package, round hoặc award lot scope; `scope_key` | dim_package, candidates notice/result, award_lot; lot scope chứa revision-derived ID |
| bridge_location | location set × geography × type; `location_set_key, geography_key, location_type` | package_location và rollup province của package; lookup địa lý chuẩn |
| bridge_party_member | party/group × member; `party_key, member_party_key` | award contractor thắng theo scope; grouping consortium/member và fallback danh tính |
| fact_procurement_demand | latest package; `package_key` | latest plan/package, package geography, matches notice/result; eligibility tiền, trạng thái quan sát và ngày công bố package |
| fact_tender_notice | latest notice theo family/identity; `notice_business_key` | matching package, notice/package geography; thuộc tính notice/round, method, hủy, published/closing timestamps |
| fact_award | một kết quả hiện hành theo scope cấp lô hoặc cấp gói; `award_business_key` | result/match, award_lot, award_contractor, Core demand/notice; winners/recipient, recover price, cancellation, ngày public và decision. Key hiện chứa revision |
| fact_savings | comparison scope; `comparison_scope_key` = `CMP:` + scope | award, dim_scope/dim_package, demand và contract_revision; baseline lot/package/contract; date từ award; verified luôn NULL. Kiểm nhiều lô trước khi so hợp đồng |
| fact_selection_round | selection round; `round_business_key` | notice, award, demand, opening revision, contract + performance; 7 khoảng thời gian, end dates và eligibility |
| fact_bidding_competition | latest opening theo notify/entity; `opening_key` = `OPN:` + revision | opening_revision/submission, matching notice và package/demand; đếm bidder/phase, currency và giá; actual open date fallback public date |

7 schema Core hiện chỉ còn được dùng làm tên temp view hoặc dạng contract legacy tương ứng: `dim_date`, `dim_party`, `dim_sector`, `dim_procurement_method`, `dim_geography`, `dim_currency`, `dim_value_band`. 4 khai báo legacy khác gồm `gold_quality_issue`, `bridge_round_document`, `bridge_evidence`, `gold_input_manifest`. Catalog vật lý `gold_spark_core` không có bảng nào trong 11 tên này.

## Gold Mart — grain, key, source và logic

Với fact, `group_key` là hash của bộ cột GROUP BY. Mọi dòng bên dưới có bộ cột grain được ghi theo cột thực tế. Dimension PK theo role trong [schema Mart](../../src/procurement/gold/marts/schema.py); joins chỉ là logical FK. Nguồn gồm [Mart facts](../../src/procurement/gold/marts/facts.py) và [Mart dimensions](../../src/procurement/gold/marts/dimensions.py).

| Bảng | Business grain / role | Input và chiến lược increment |
|---|---|---|
| fact_demand_daily | `report_date, geography_key, sector_key, value_band_key, currency_key` | demand theo package published date; counts và planned amount đủ điều kiện; thay các tháng ảnh hưởng |
| fact_notice_daily | `report_date, geography_key, sector_key, method_key, notice_family` | tender notice theo published date; count/hủy; các tháng ảnh hưởng |
| fact_award_daily | `report_date, geography_key, sector_key, method_key, currency_key` | award theo published date; total/effective scopes và amount; các tháng ảnh hưởng |
| fact_savings_daily | `report_date, geography_key, sector_key, method_key, value_band_key, currency_key` | savings + demand, comparison date; tử/mẫu descriptive/verified/contract; các tháng ảnh hưởng |
| fact_duration_daily | `report_date, sector_key, method_key, metric_key` | selection round explode 7 metrics và ngày kết thúc tương ứng; lưu duration_sum, sample/excluded counts; các tháng ảnh hưởng |
| fact_supplier_daily | `report_date, geography_key, sector_key, currency_key, party_key, recipient_allocation_state` | award published date; recipient set/scope, không có activity cohort bidder; các tháng ảnh hưởng |
| fact_status_daily | `report_date, status_key, sector_key` | demand snapshot tại observation_day; status pair notice/award; overwrite toàn bảng |
| fact_bidding_competition_daily | `report_date, geography_key, sector_key, method_key, value_band_key` | competition + demand; opening counts, bidder samples/price; các tháng ảnh hưởng |
| dim_date | ngày lịch; `date_key` | base calendar, event range, observation và ngày trong plan/package/notice/result. Recompute |
| dim_sector | taxonomy × mã ngành; `sector_key` | base, bid field từ package/notice + mapping/version; union/replace |
| dim_geography | geography version × province/sentinel; `geography_key` | province mapping và package locations; union/replace |
| dim_value_band | currency/policy × khoảng tiền; `band_key` | configured VND bands + sentinels; giữ nguyên trong incremental |
| dim_currency | mã tiền/sentinel; `currency_key` | package/notice/reoffer/result/award lot; union/replace |
| dim_procurement_method | mapping × tổ hợp phương thức/flags/type; `method_key` | candidates package/notice; union/replace |
| dim_duration_metric | một metric khoảng thời gian; `metric_key` | 7 mã/hệ đơn vị hardcoded; giữ nguyên trong incremental |
| dim_party | party/recipient bucket; `party_key` | core_dim_party từ winners/plan/notice; thêm bucket nếu award tham chiếu thiếu; union/replace |
| dim_progress_status | cặp notice/award observation state; `status_key` | DISTINCT states trên Core demand; runner xem static và giữ nguyên trong incremental dù builder lấy từ fact |

Manifest lưu riêng Dagster deps và BI SQL refs. Có các lệch đã xác nhận: Dagster gắn `project_*` vào Core nhưng `SILVER_INPUT_TABLES` không đọc; Dagster liệt kê `opening_submission` cho party bridge nhưng bridge code dựa vào award winners; status Dagster trỏ selection/award/scope nhưng Mart builder đọc Core demand. Khi chuyển contract, chốt dependency theo dữ liệu thật và test gate cho các trường hợp này, giữ riêng date roles, reader provenance và quan hệ FK logic.

## Đối chiếu catalog vật lý ngày 17/12/2026

SeaweedFS đã được khởi động lại trên volume hiện có sau khi IP Tailscale mà Docker dùng để bind REST/S3 xuất hiện. Từ 09:25 đến 09:26 giờ Việt Nam, REST Iceberg trả metadata và Trino 476 đọc dữ liệu tại snapshot đã pin của cả 48 bảng. Ba namespace chính khớp registry, gồm đầy đủ cột, thứ tự, kiểu, nullability, partition transforms, format v2 và các properties được DDL đặt rõ. Khi so kiểu DECIMAL, đã chuẩn hóa khoảng trắng trong precision/scale. Catalog còn 8 bảng trong `gold_ml` và 1 bảng trong `bi_experiments`, được liệt kê theo tên ngoài phạm vi đối chiếu schema R0.

| Namespace | Bảng đọc được | Tổng dòng tại các snapshot đã pin |
|---|---:|---:|
| `silver_spark` | 21 | 33.298.490 |
| `gold_spark_core` | 10 | 22.590.400 |
| `gold_spark` | 17 | 5.192.277 |

- [Metadata Iceberg](runtime/runtime_catalog.json) có schema/field IDs, partition spec IDs, properties được lưu, snapshot history gồm 420 snapshot và 48 refs `main`. Main snapshot và contract từng bảng vẫn trùng ở lần đọc lại sau khi đếm. Các snapshot được pin riêng theo bảng bằng `FOR VERSION AS OF`; lần đọc này không kiểm chứng publication atomic giữa bảng.
- [Tổng hợp số dòng và câu SQL](runtime/runtime_count_summary.json) và [CSV theo scope](runtime/runtime_scope_counts.csv) có 2.378 dòng thống kê theo tháng của date role, resource/currency khi có, tách ngày NULL, ghi min/max cùng số ngày phân biệt trong từng nhóm. Cùng một dòng Core có thể thuộc nhiều date roles. Tổng theo bảng dùng một date role, các role khác cho cùng tổng. Số dòng là baseline đọc, chưa phải đối soát KPI hoặc raw conservation.
- `contract_revision` có 79.734 dòng và 79.665 `revision_id` phân biệt, với 69 ID xuất hiện qua nhiều `source_date`. Cả tám bảng revision được kiểm có 0 khóa trùng theo cặp `(source_date, revision_id)` trên snapshot đã pin. Đây là bằng chứng thực tế cho S02; chưa xác nhận quy tắc canonical của ADR-006.
- [Watermark và receipt](runtime/runtime_watermark_check.json) cho thấy 12/12 snapshot Silver đầu vào của lần Gold `PUBLISHED` mới nhất còn trùng `main` tại thời điểm kiểm; event scope của run đó kết thúc 02/11/2026. Ở tầng trước, 52 ngày `bid_opening` có receipt `PUBLISHED` trỏ commit khác current Bronze, và một ngày `contractor_result` có receipt chưa ở trạng thái `PUBLISHED`. Đây là chênh lệch control-plane; chưa chạy refresh hoặc khẳng định ảnh hưởng KPI.
