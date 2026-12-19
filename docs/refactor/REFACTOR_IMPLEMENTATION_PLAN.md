# Master Implementation Plan — Procurement Lakehouse

**Trạng thái: chờ review.** Phần đã có nằm trong working tree và giữ nguyên. Mỗi lượt duyệt riêng scope, bằng chứng và PASS/FAIL/BLOCKED. Chỉ công bố release ở môi trường được phép, giữ stack và Bronze VNEPS hiện tại.

## Thứ tự và ưu tiên

```mermaid
flowchart LR
  A["R0 · bảo toàn baseline"] --> B["R1 · catalog tương thích"]
  B --> C["R2 · Silver canonical"]
  C --> D["R3 · correct incremental và release"]
  D --> E["R4 · Gold V4 và NSO"]
  E --> F["R5 · serving, benchmark và recovery"]
  F --> G["R6 · cutover khi duyệt"]
  D --> H["R4.N · NSO shadow"]
  H --> F
```

**R3.1 và các guard R3.2 đã PASS trên shadow.** R3 vẫn cần S02/G07, dependency closure, Silver multi-table manifest và đối soát quy mô đầy đủ. Nhánh R4.N độc lập đã kiểm thử [6/6 workbook](r4_nso_silver_v2.md) và chưa làm đổi KPI VNEPS. R0 backup vẫn là điều kiện cho cutover. [R3.1](r3_1_gold_incremental_manifest.md) · [R3.2](r3_2_gold_scope_safety.md) · [R4.N v2](r4_nso_silver_v2.md)

Độ phức tạp bên dưới phản ánh số hệ thống và quan hệ cần xác minh. Khoảng ngày công là ước lượng tổng effort kỹ thuật cho phần còn lại mỗi phase, không tính chờ phê duyệt, backfill/benchmark chạy máy và không cộng các phần có thể làm song song.

## R0 · Bảo toàn baseline và khóa phạm vi

- **Mục tiêu / audit:** T01, A01, A02 inventory. Cố định baseline và khả năng phục hồi. Inventory 48/48 và R0 regressions đã có. Backup/restore và phê duyệt grain còn **BLOCKED**.
- **Thứ tự và thiết kế:** 1. Pin HEAD, lưu danh sách working tree và checksum input. 2. Xin scope bảo vệ refs và export PostgreSQL/BI. 3. Tạo bản replay phục hồi độc lập. 4. Khóa fixture oracle và cửa sổ test. Giữ 48 bảng và 4 ADR hiện có, bổ sung evidence trong `docs/refactor/`, không cần sửa transform.
- **Migration / test:** Backup trước bất kỳ setting retention nào. Kiểm checksum và schema export, restore vào DB/BI tạm, thử đọc refs cũ sau runner chạy, replay cùng input hai lần, chạy job CI pinned và lưu kết quả. Benchmark chỉ ghi baseline workload.
- **Gate / rollback:** Inventory và khôi phục replay PASS, retained refs đọc được, có người duyệt scope và khóa đích theo từng domain. Lượt thử dùng môi trường cô lập, rollback quay lại baseline docs/sandbox. **Phức tạp trung bình, 1–2 ngày công** cho phần snapshot/backup. Chờ quyền hạ tầng và owner dữ liệu.

## R1 · Quản lý bảng dùng chung

- **Mục tiêu / audit:** A01/A02/A04. R1 đã **PASS shadow** ở shared contract cho 21 Silver và 27 Gold. Tổng hợp lineage và migration rehearsal còn PARTIAL.
- **Thứ tự và thiết kế:** 1. Giữ `spark/table_contract.py`, `spark/iceberg_writer.py` và `silver/resources/registry.py`. 2. Giữ `gold/core/schema.py`, `gold/marts/schema.py`, `gold/schema.py` làm registry đọc chung. 3. Đối chiếu actual lineage với Dagster/BI và gỡ hardcode khi consumer chuyển. 4. Chốt compatible schema migration và ghi version. Legacy JSON đã rời runtime working tree, lưu inventory con đường cũ.
- **Migration / test:** Existing table validate-first, fresh bootstrap shadow, rerun idempotent, assert schema/spec/properties/field IDs. Thêm nullable giữ IDs, drift fail trước stage, breaking grain dùng bảng shadow. Regression compare all rows trong cửa sổ sáu tháng chưa chạy, mẫu 27 bảng đã qua. Đo overhead bootstrap/validate metadata.
- **Gate / rollback:** Contract 48/48, parity được chứng minh trên scopes đã duyệt. Rollback dùng cùng dữ liệu với registry cũ hoặc release cũ và giữ field IDs. **Phức tạp nhỏ–trung bình, 1–2 ngày công** cho phần rehearsal/lineage. Sau gate mở R2 và chuẩn bị full replay.

## R2 · Silver correctness và canonical selection

- **Mục tiêu / audit:** S01/S02/S03, chuẩn bị G07. S01 theo chính sách giữ dữ liệu và S03 trong phạm vi replay đã kiểm có **PASS**, S02 mở.
- **Thứ tự và thiết kế:** 1. Phê duyệt khóa entity/revision/observation và rule family cho sáu resources. 2. Tạo fixtures duplicate cross-day, late, conflict, child IDs và authoritative removal. 3. Nâng normalization/dedup trong `silver/common/` và transforms resource, giữ input payload schemas riêng. 4. Ledger changed parents/dates với before/after refs từ `silver/control/`. 5. Canonical current view dùng policy versioned. Nếu pilot mở thầu được duyệt, shadow watcher/checkpoint là nhánh riêng sau khi verify manifest replay.
- **Migration / test:** Rebuild observation Silver shadow từ Bronze commits đã pin. Bắt đầu resource/fixture nhỏ, mở rộng sáu tháng theo tháng. So row conservation từng file/ngày, PK/FK, matching child, daily vs monthly, retry, missing/empty/invalid, checksum và explicit removal. So quá trình cũ/mới theo code và lý do intentional. Benchmark files, skew, write amplification.
- **Gate / rollback:** Đồng nhất khi rerun và backfill; mỗi accepted row được cân đối; 0 orphan trong cohort bắt buộc; committed-empty giữ dữ liệu đúng ngày; canonical join không fan-out. Bỏ candidate, giữ reader và baseline Bronze/Silver release cũ khi trượt. **Phức tạp cao, 3–6 ngày công**. Cần source owner xác nhận stable external IDs và conflict policy.

## R3 · Incremental correctness và publication

- **Mục tiêu / audit:** G01–G04, O01, M01, Q01. G01 **PASS** fixture bằng pinned rebuild. O01 **PASS** cho rebuild shadow và Trino pin, **BLOCKED** với reader production. Hoàn tất trước KPI ảnh hưởng cohort.
- **Thứ tự và thiết kế:**
  1. **R3.1 release path.** Dùng `gold/control/releases.py`, `gold/control/watermarks.py`, `gold/runner.py`, `gold/source.py` và các control modules Silver. Tách opt-in shadow. Pin một Silver release và active Gold refs. Cho Gold incremental lựa chọn safe rebuild thông qua cùng manifest khi chưa bảo đảm scope, và chạy Trino/Superset pilot đọc cùng release. Fingerprint gồm input refs, event/as-of, version contract/rule/taxonomy và target. Cùng snapshots nhưng khác fingerprint phải có work. Receipt và pointer atomic, xử lý conflict/mất ACK.
  2. **R3.2 affected scopes.** Sau gate S02/G07, dùng closure theo parent, before/after relations và date roles. Child-only, delete, cancel, chuyển tháng/năm đều đưa cả scope cũ và mới vào candidate. Thay toàn bộ affected parent group hoặc explicit deletes có evidence. Dùng cùng transform cho rebuild và incremental. Fallback nếu snapshot ancestry hoặc nguồn xóa không đủ bằng chứng.
  3. **R3.3 quality và retention.** Thêm exact invariant theo currency, keys/FK, disjoint scope, sums và independent expected. Bảo vệ refs active/previous/in-flight và recovery trước khi chỉnh `spark/maintenance.py`. Reconcile orphan candidate khi kết quả DB đã rõ.
- **Migration / test:** Dựng Gold shadow từ một baseline nhất quán để dọn award stale. Replay cùng input hai đường incremental và full trên sáu tháng. Stage/fail từng điểm, corrupted manifest, true concurrent writers, lost ACK, restart, rollback, maintenance còn reader và Trino query/session. Đo fallback G01, lượng affected keys/tháng, p95 compaction/read, bytes và memory. Chạy DQ cho cả candidate và published refs.
- **Gate / rollback:** Exact multiset/giá trị ở tất cả bảng tương thích với cùng grain. Không advance watermark khi fail, old hoặc new release đầy đủ trong một reader session. Old/new month và orphan/unknown/currency tests phải qua. Active và previous refs còn sau maintenance dry-run. Rollback bằng manifest generation CAS và bundle trước, giữ namespace cũ và không reverse DML. **Phức tạp cao, 5–9 ngày công**. Cần R0 protect refs và R2 cho scoped path. Chuyển R4 sau khi correctness và serving pin thỏa trên shadow.

## R4 · Gold V4 và NSO

- **Mục tiêu / audit:** G05–G07, D01/D02, A03, B02. **Đã bắt đầu R4.N** với [6 workbook Silver, F09 và phần NSO của E01/E02](r4_nso_release.md) trên shadow. [F01 và liên kết F02](r4_plan_market.md) đã đối soát sáu tháng. [F03 và M03/M08](r4_notice_market.md) đã kiểm theo ngày công bố đầu tiên. [F04–F08](r4_selection_f04_f08.md) đã đối soát theo nhóm TBMT. [F05 theo ngày kết quả, DM03 và DM05](r4_result_market.md) đã triển khai shadow. [DM01, DM02, DM04, V02, V03 và V05](r4_dashboard_marts.md) đã triển khai dạng DataFrame shadow. [E01/E02 năm 2023–2024](r4_annual_economy.md) đã kiểm shadow. [Quy đổi VN_34](r4_vn34.md) trong shadow. [Bản 34 tỉnh mốc 2020](r4_vn34_2020.md) đủ ba năm 2023–2025 trên shadow. Còn xác nhận cơ sở giá P08 và kiểm parity incremental. KPI tích hợp chưa phát hành. Scope 9 logical facts, dims/bridges dùng chung, 11 serving contracts và 65 KPI. Mỗi tab phát hành theo metric eligibility.
- **Thứ tự và thiết kế:**
  1. Chốt semantics M02, notice/reoffer, award scope/geo, bidder/consortium, actual-open, complete result và verified price basis. Đặt contract version và independent expected trước coding.
  2. Giữ `gold/core/` với F02/F03/F04/F05 và F07/F08 đang có. Thêm F01 và F06 sau fixture. Bổ sung public recipient relation và V02/V03 current views. Tách reported/observed, unknown và verified zero. V04 preserve scope, negative delta và median đúng grain.
  3. Nhánh R4.N. Thêm một parser registry nhỏ của NSO trong Silver, one observation table và file manifest; V04.02 → V03.10, V03.12, V02.63 → V03.16, V04.08. Thêm F09, indicator dimension và crosswalk versioned sau khi có metadata. Để V03.12 raw chờ unit/basis. F09 map quốc gia/tỉnh theo đúng level và year.
  4. Thêm 11 serving contracts theo hướng view-first trong `gold/marts/` và SQL Trino. Phát hành Market trước, sau đó Competition/Efficiency mô tả, Lifecycle, Contractor sau F06, Province/Macro khi NSO và procurement qua gate. Giữ 17 Mart thực trong migration; chưa gỡ physical objects.
- **Migration / test:** Shadow backfill atomic facts theo event/observation lineage, reconcile reuse keys và expected semantics. Contract tests theo 65 KPI, cross-geo/time/currency, duplicate scope và NSO cell conservation, status/hash re-run, revisions và missing year/geo. A/B DM04/E01/E02, competition/savings read latency và build cost trên cùng snapshots.
- **Gate / rollback:** KPI publish có expected độc lập và SQL Trino kiểm chứng. 2.328 NSO ô được đối chiếu, 84 ô thiếu giữ NULL; một province/year/boundary, ratio/cohort và p95 có bằng chứng. Các KPI thiếu dữ liệu có trạng thái và nhãn duyệt. Rollback qua previous compatibility release, rút tab/version từ serving. **Phức tạp rất cao, 8–15 ngày công**. Phụ thuộc R3, NSO metadata/crosswalk và user duyệt KPI semantics.

## R5 · Serving, vận hành và readiness

[R5.2](r5_2_readiness.md) đã diễn tập khôi phục metadata, đo tải đọc và kiểm Dagster trên shadow. **NO-GO cho R6** do còn thiếu luồng V4 cho 2026, bảo vệ pin, parity thực và nghiệm thu vận hành.

[R5.1](r5_1_parity.md) đã kiểm tra parity trên dữ liệu kết hợp và lỗi trước, sau commit. Chưa xác định được cặp snapshot Silver thay đổi thật trong kỳ.

[Dashboard V4 tháng và năm](r5_complete.md) mở rộng [bản theo năm](r5_superset_v4.md). Đã kiểm tra [E02](r5_e02_shadow.md), dữ liệu ba năm, bản sao bốn bảng và rollback trên shadow. Chưa chuyển hệ thống đang phục vụ.

- **Mục tiêu / audit** O02, B01, T02, A05, I01 và M01 vận hành. Đang triển khai trên shadow. Giữ Power BI hiện tại đến khi đối soát xong các bên sử dụng.
- **Thứ tự và thiết kế:** 1. `orchestration/spark_lakehouse.py` lấy asset deps từ contracts có kiểm, emit materialization theo publish. 2. `bi/superset_dashboard.py` và `infra/superset/bootstrap.py` bundle theo version/release và ownership. 3. Test Trino release pin giữa charts và cache. 4. Runbook, liveness, lag/quality/retry, least privilege. 5. Benchmark workload và backfill toàn cửa sổ, chốt go/no-go.
- **Migration / test:** Import bundle cô lập, backup metadata/filters, đổi route shadow theo release. Test cold/warm p95, concurrency, dashboard 6 tab, lỗi import, unrelated datasets, stale cache, rollback drill và secure config. Chạy thêm cửa sổ một năm 01/11/2025–31/10/2026 khi sáu tháng đã PASS, giữ NSO theo năm.
- **Gate / rollback:** P0 all PASS, no mixed release, no unexpected hard regressions, freshness đúng, phục hồi được dashboard và writer. Physical decisions có benchmark, quyền và thời gian cutover được duyệt. Rollback route sang bundle trước, restore backup khi cần. **Phức tạp cao, 4–8 ngày công**. Nếu còn lỗi logic trở về R2–R4 theo finding, hoặc phát hành subset được duyệt khi nghiệp vụ cho phép.

### Phần còn lại trước R6

- [R5.3](r5_3_storage.md) đã kiểm kê và diễn tập ba bucket trên mẫu sáu nguồn. Giữ source of truth Bronze tại PostgreSQL.
- [R5.4–R5.5 đã kiểm trên mẫu shadow](r5_4_5_5.md). Chưa nghiệm thu toàn kỳ hay cutover.
- R5.4 đồng bộ đường ghi Bronze, watcher, kiểm tra chất lượng và NSO. Thử retry, commit rỗng, file đến muộn và rollback trong shadow.
- R5.5 kiểm lại Silver đa bảng, S02/G07 và bảo vệ refs. R5.6 mở Gold V4 đến hết tháng 10/2026 sau đối soát coverage, YTD/YoY cùng kỳ và NSO đúng năm.
- [R5 Final](r5_final.md) PASS trên shadow một worker. Đã bắt đầu kiểm tra trước chuyển luồng.
- [Báo cáo R5.6–R5.8](r5_6_7_8.md) đã kiểm trên shadow. Chưa đạt điều kiện chuyển R6.
- R5.7 kết nối luồng Dagster V4. R5.8 tổng diễn tập migration và backfill K3s, kiểm hiệu năng, phục hồi và đối chiếu toàn bộ trước phê duyệt.

## R6 · Cutover theo phê duyệt

- **Mục tiêu / audit:** Đóng A03/A05 theo acceptance và xử lý rủi ro production. **[Cutover](cutover.md) đã chuyển luồng mặc định và lịch. Còn theo dõi chu kỳ tự động đầu tiên.** N01/N02/W01 production theo dõi riêng, trừ khi trở thành dependency bắt buộc của rollout.
- **Thứ tự / migration:** 1. Duyệt window, verify backups/refs và catch-up. 2. Tạm dừng writers/schedules cạnh tranh. 3. Chuyển pointer bằng CAS và route sang versioned bundle đã kiểm. 4. Verify Trino/Superset/KPI, lag, readiness. 5. Resume và theo dõi trong window đã duyệt. Không gỡ bảng hay snapshot cũ trong phase.
- **Test / gate:** Smoke queries thực, state release nhất quán, coverage và alert đúng. Rollback trong RTO đã chốt qua drill thực. Go/no-go do owner phê duyệt. Đảo pointer và route về bundle trước nếu mismatch, giữ writers paused đến khi xác nhận.
- **Phức tạp cao về vận hành, 1–3 ngày công** cộng observation window. Cleanup/decommission là một quyết định và lịch riêng sau khi kết thúc rollback window.

## Thứ tự phê duyệt

1. Scope và owner cho R0 backup/retention, R3.1 shadow release path, và quyền chạy benchmark.
2. S02/G07 identity/ranking và chính sách explicit removal để mở scoped replacement.
3. KPI semantics, NSO scope và metadata/crosswalk để mở R4.
4. Serving approach và điều kiện tối ưu vật lý sau benchmark.
5. SLO, RTO/RPO, observation/rollback window và go/no-go R6.

## Rủi ro chính theo phase

| Phase | Rủi ro | Kiểm soát trước khi chuyển |
|---|---|---|
| R0 | Snapshot hết hạn hoặc backup thiếu BI filters/ownership | Thử restore thật và đọc pinned refs trước khi dùng làm baseline |
| R1 | Cột cùng tên nhưng đổi field ID hoặc tính chất Iceberg | Test metadata trước/sau, giữ compatible schemas và mapping field ID |
| R2 | Dedupe bỏ observation hợp lệ hoặc child nhân dòng qua ngày | So daily với monthly, kiểm per-file conservation và PK/FK trên canonical cohort |
| R3 | Publish lệch phiên bản, thiếu vùng sửa hoặc rebuild thường xuyên quá tốn | Dùng manifest pin và kiểm lỗi, so exact full rebuild, đo fallback trước tối ưu |
| R4 | Tử/mẫu, tiền hoặc địa giới sai dù bảng đủ dòng | Independent fixtures, eligibility/coverage và review theo từng KPI |
| R5 | Cache hoặc bundle update sai release, backfill quá tài nguyên | Managed ownership, bundle versioned, query IDs/cache checks, batch và workload benchmark |
| R6 | Writer cũ tiếp tục ghi hoặc rollback refs không còn | Freeze cạnh tranh, verify refs và thử CAS + bundle rollback trong window đã duyệt |

Các đề xuất kỹ thuật và test case chi tiết nằm ở [Kiến trúc](TARGET_ARCHITECTURE.md), [Hợp đồng](TABLE_AND_KPI_CONTRACTS.md) và [Migration/Acceptance](MIGRATION_AND_ACCEPTANCE_PLAN.md).
