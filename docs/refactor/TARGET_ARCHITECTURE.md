# Kiến trúc đích Silver, Gold và Dashboard V4

Trạng thái **đề xuất để duyệt**. [Hiện trạng và bằng chứng](CURRENT_STATE_ASSESSMENT.md) · [Hợp đồng](TABLE_AND_KPI_CONTRACTS.md)

```mermaid
flowchart LR
  B["Bronze VNEPS · committed Parquet"] --> S["Silver · observations + DQ"]
  X["NSO XLSX · immutable file + provenance"] --> E["Silver NSO · observation dài"]
  S --> R["Manifest Silver · input và output refs"]
  E --> R
  R --> C["Gold Core · facts, dims và bridges"]
  C --> M["Gold Mart · views và aggregates có benchmark"]
  C --> G["Manifest Gold · refs + quality + fingerprint"]
  M --> G
  G --> T["Trino · pin release cho toàn bộ lần tải"]
  T --> D["Superset V4 · 6 tab"]
```

## Quyết định đã kiểm chứng, đề xuất và phần còn thiếu

| Chủ đề | Đã kiểm chứng | Đề xuất / bằng chứng còn thiếu |
|---|---|---|
| Quản lý bảng | TableSpec render và validate cho 48 bảng đã kiểm, R1 Gold khớp bản cũ ở sample | Giữ `spark/table_contract.py`, schema cạnh transform và registry hiện có. Chỉ thêm metadata cần cho migration, lineage hoặc DQ có consumer |
| Identity và current | Có revision lặp qua ngày và ranking theo nguồn hiện khác nhau | Observation grain cho Silver, canonical selection logic versioned cho Gold. Chờ nguồn xác nhận lot, reoffer, display code, bidder và tombstone |
| Ghi và publish | G01 đúng trên shadow bằng rebuild. Manifest Gold rebuild pin 27 refs, Trino qua test crash và rollback | Mở rộng release có kiểm chứng sang Silver/Gold incremental và Superset. Rebuild là đường an toàn cho phạm vi chưa chứng minh. Scoped replace sau benchmark |
| NSO | Sáu workbook có 2.328 ô dự kiến, đã kiểm kiểu và missing | Tách một luồng nhập XLSX, một bảng observation dài. Metadata V03.12 và crosswalk địa giới 2025 vẫn thiếu. Dùng granularity năm |
| Serving | Có 17 Mart và BI hiện tại, chưa có workload A/B của V4 | View-first cho 11 hợp đồng logic. Đo 3 ứng viên DM04/E01/E02. Giữ compatibility đến khi owner dependency ký nghiệm thu |

## Silver VNEPS và NSO

Giữ parser, schemas và transform theo resource. Registry mô tả input, output, dependencies, grain, logic version; runner điều phối chọn commit → transform → kiểm tra → stage → publish. Chuẩn hóa native Spark cho ngày/tiền/currency và các sentinel. Dedupe theo khóa observation và source shape, log số dòng bị gộp và conflicts, giữ evidence nguồn. Parent và child chứa cùng lineage của observation hoặc một mapping canonical đã kiểm. Kiểm output ngoài scope giữ nguyên bằng pin snapshot trước/sau.

- Tách **business entity**, **source revision** và **observation**. Candidate observation key gồm source/resource, ngày quan sát và revision trong namespace nguồn. Xác minh tính unique cho child có ordinal và tie giống nhau trước khi khóa contract. Canonical selection đi theo source version và evidence timestamps đã định nghĩa theo family. Tie thiếu bằng chứng vào issue/unknown. Hash chỉ làm deterministic tie-break khi quy tắc cho phép.
- `committed-empty` → `SKIPPED_EMPTY`, không thay snapshot của ngày đó. `missing`, file lỗi hoặc schema lạ → trạng thái riêng, không nâng watermark. Chính sách “xóa” dùng explicit end-of-life/tombstone hoặc authoritative replacement đã kiểm chứng. Chỉ thay recovery history trong phạm vi từng release.
- Bid opening: giữ đường đang phục vụ. Nếu duyệt pilot riêng, lưu ingestion day theo Việt Nam cùng published date của notice và timestamps sự kiện, tránh sửa lại layout Bronze toàn bộ. Dùng checkpoint tách biệt và so retry/lost ACK trước nối Silver.
- NSO: file gốc immutable theo dataset/release/hash, lưu provenance phát hành và ingest timestamp. Registry parser nhỏ theo các shape workbook. Một bảng `silver_nso_observation` có `dataset_code`, source series, geo label/level, year/status, breakdown, unit/scale, price basis/base year, raw/value, missing reason, source sheet/cell, release/hash và trạng thái mapping. Dùng khóa series × geo nguồn × year × breakdown × basis × release. Byte trùng replay no-op. Cùng release label với hash khác cần reconcile và phê duyệt revision. **V04.02** trước, rồi **V03.10**, sau đó bốn workbook còn lại. HDI ngoài V4. [Kiểm workbook](gold_v4_readiness_plan.md#profile-gói-nso)

## Iceberg và bảo vệ release

| Nhóm | Baseline giữ lại lúc migration | Thử nghiệm có điều kiện |
|---|---|---|
| Silver VNEPS + governance | Format v2, WAP, MOR. `months(source_date)`; replace đúng ngày, thêm resource cho bảng dùng chung | Parquet/ZSTD ghi explicit sau parity hoặc A/B. So MOR/COW theo tỷ lệ update/delete, số delete files, số bytes và p95 Trino |
| Gold Core facts và bridges | v2, WAP, Parquet/ZSTD, unpartitioned, MOR contract hiện có | COW cho Core thiên đọc nếu benchmark tốt. Thử `months(award_published_date_key)` hoặc event key phù hợp trên fact lớn nếu old/new scope và Trino pruning đạt. Không partition theo key UUID, tỉnh-ngày |
| Gold Mart hiện có | 8 fact tháng theo report date, 9 dim unpartitioned. Replace cả tháng ảnh hưởng hoặc cả bảng cho status | View-first. Chỉ giữ aggregate vật lý khi đo được lợi ích cùng semantics và grain. Dim nhỏ full replace, unpartitioned |
| NSO và E01/E02 | Bảng observation nhỏ unpartitioned, explicit replace theo release trong nhánh kiểm soát | F09 unpartitioned, annual key. Có thể so view với annual projection nhỏ khi chi phí query hoặc serving justify |

Giữ default sort order lúc parity. A/B `(source_date, parent_key)` ở Silver và `(event_date, scope_key)` ở Core lớn nếu lượng file và pattern reads phù hợp. Thử 128/256/512 MiB cho bảng lớn trên cùng workload. Đo sizes thực tế, số small/delete files, manifest, CPU và shuffle, thay vì xem target là kích thước file được đảm bảo. Dùng hash distribution cho partitioned khi có lợi. Tách writer profile khỏi catalog credentials/runtime config. Thêm cột nullable qua migration explicit và kiểm field ID. Breaking change về type, partition/grain hoặc identity dùng shadow version và rebuild.

Mỗi release gồm pin input commit/snapshot và output refs ở từng bảng, event bounds/as-of, rule/contract/taxonomy versions, chỉ số DQ, coverage và fingerprint. Stage các bảng trên nhánh riêng, audit trước khi chốt pointer và receipt trong cùng transaction PostgreSQL. CAS generation chặn stale writer, mất ACK xác minh persisted run ID. Gold incremental đọc manifest Silver, ledger phạm vi trước/sau, và active Gold refs. Với child-only correction hoặc quan hệ đổi, xử lý tất cả parent, date roles và tháng ảnh hưởng, kể cả partition hết dòng. Khi thiếu closure, rebuild từ input đã pin. No-op chỉ khi fingerprint và active release khớp.

Reader pin một manifest cho toàn bộ dashboard load, attach release ID vào query/cache, dùng `FOR VERSION AS OF`. Rollback kiểm đủ refs và chuyển pointer/bundle về release trước. Giữ active, previous, watermark/replay, các candidate còn chạy và ref liên quan tới commit chưa rõ. Đề xuất cửa sổ rollback 30 ngày để duyệt theo SLA/chi phí. Least privilege và dry-run phải qua drill trước expire/orphan cleanup. Compaction đi sau correctness, snapshot protection và chỉ khi file stats cho thấy cần.

## Gold Core và Gold Mart

Gold Core là lớp hợp đồng grain và lineage cho plan, package/demand, notice, round, award, submission và economics. Giữ competition/savings vật lý hiện tại trong correctness, rồi so Core view với persisted facts. Dims/bridges dùng chung, bridge location/consortium giữ quan hệ đa trị để tra cứu, monetary/ranking facts dùng single authoritative attribution hoặc bucket multi/unknown. Tránh join awards × submissions ở grain khác nhau. So tiền đúng currency và price basis. Giữ terms raw và reason nếu exclude.

Gold Mart biểu diễn semantic contracts cho sáu tab bằng views hoặc aggregate có lập luận chi phí. E01 country-year và E02 province-year-boundary ghép sau khi procurement và NSO đều aggregate đúng grain, năm, basis và geo. `release_id`, coverage, as-of, definition version và cohort được giữ qua serving. Proof hiện tại của Trino kiểm snapshot pin, còn phương án pin cả một lần tải Superset phải xác minh SQL, cache, old/new concurrent sessions và rollback bundle.

| Cần user duyệt | Mặc định đề xuất | Ảnh hưởng nếu chưa duyệt |
|---|---|---|
| D01 · Identity / canonical | Chọn observation/revision/current theo từng resource. Stable award/bid/round/lot chỉ dùng ID nguồn đã chứng minh | Giữ fallback và BLOCKED cho scoped replace/stable counts khi key chưa rõ |
| D02 · Coverage / semantics | Giá gói quan sát cho M02 với nhãn riêng, known-outcome cohort cho win rate, chỉ verified savings khi đủ chứng cứ, single geo có bằng chứng | M02 budget thật, S09, một phần bidder/funnel chưa phát hành |
| D03 · NSO / địa giới | [VN_34](r4_vn34.md) mặc định cho V4 shadow, giữ VN_63 để replay lịch sử. NSO chỉ ghép đúng năm và phạm vi | P08, correlation/lag vượt hệ địa giới giữ NULL hoặc hiển thị thiếu coverage |
| D04 · Publish và retention | Mở rộng manifest trước KPI mới. Bảo vệ refs và chốt retention/rollback theo SLA | Dừng cutover/cleanup. Trino pilot tiếp tục chỉ đọc trên shadow |
| D05 · Physical và rollout | Giữ 48 bảng tương thích. Duyệt từng KEEP/VIEW/materialize qua benchmark; chuyển từng tab đủ bằng chứng, Power BI giữ contract cũ | Chưa thay/bỏ đối tượng đang phục vụ |

Đối chiếu với [ADR-006](../decisions/0006-silver-observation-identity.md), [ADR-007](../decisions/0007-gold-stable-business-keys.md), [ADR-008](../decisions/0008-iceberg-table-contracts-and-migration.md) và [ADR-009](../decisions/0009-iceberg-release-publication.md). Cả bốn đang Proposed.
