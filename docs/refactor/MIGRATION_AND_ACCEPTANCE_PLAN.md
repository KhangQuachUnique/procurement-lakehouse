# Migration, kiểm thử và nghiệm thu

**Trạng thái: kế hoạch để duyệt.** Môi trường nghiệm thu gồm fixtures và shadow có control DB riêng. Lượt đánh giá này chỉ đọc catalog/dữ liệu đã pin và viết báo cáo. [Baseline thực tế](CURRENT_STATE_ASSESSMENT.md) · [Các phase](REFACTOR_IMPLEMENTATION_PLAN.md)

## 1. Migration và rollback

| Bước | Thực hiện | Evidence phải lưu |
|---|---|---|
| 1. Pin và backup | Khóa commit/working tree, contract/rule/taxonomy versions và timezone. Xuất schema, field/spec IDs, properties, refs, Bronze commit map, PostgreSQL controls, Superset exports/owners và dependency Power BI Parquet. Duyệt phạm vi bảo vệ refs trước khi tạo tag | Manifest kiểm checksum, versions, snapshot IDs và lần restore vào DB/BI tạm |
| 2. Bootstrap shadow | Namespace Silver/Core/Mart và DB control riêng, cùng engine versions và quyền tối thiểu. Add nullable giữ field IDs, breaking changes dùng shadow version. Pin cùng đầu vào cho hai đường replay | Validate 48/48 contracts tương thích, schema/spec/properties drift dừng trước stage, bootstrap rerun no-op |
| 3. Backfill | Fixture nhỏ → resource/scope đại diện → 01/05–31/10/2026 → 01/11/2025–31/10/2026 để đối soát một năm. Chạy batch theo tháng, giới hạn theo preflight stats. Tách event window và source_date, lấy lookback cần cho first-observed, late revisions và contract. NSO dùng full-year | Raw/valid/quarantine/dedup theo file/ngày, mapping old/new, batch receipts, issue counts và chênh theo business reason |
| 4. Catch-up và dual read | Pin delta sau baseline bằng input releases. Thử late/delete/reparent, so scope cũ/mới. Trino/Superset đọc candidate trong shadow. Serving hiện tại dùng route cũ | Watermark lag, candidate refs, approved KPI diffs, release IDs mỗi chart và BI smoke |
| 5. Go/no-go | Verify backup/restore, refs, scope, rights và P0. Tạm dừng writers cạnh tranh trong window duyệt. CAS pointer và route bundle mới, kiểm lại trước khi resume | Người duyệt, timestamp, release trước/sau, RTO/RPO, SLO và alert |
| 6. Rollback nếu fail | Dừng writer affected, kiểm previous refs, CAS pointer về release trước và route/cache về bundle cũ. Nếu chưa commit, giữ active cũ và kiểm staging. Mất ACK thì xác minh manifest/receipt trước retry | Release ID, generation, query IDs, chênh lệch kết quả, lag và thời gian phục hồi. Cleanup refs/bảng chờ window và duyệt riêng |

**So dữ liệu.** Với R1 compatibility, so schema và multiset hai chiều (`EXCEPT ALL`), keys/counts/nulls, bytes logic của DECIMAL theo currency, FK và multiplicity. Chỉ bỏ volatile field có ghi rõ, như `release_id`. Với semantic correction, so incremental với full của cùng phiên bản rule, rồi phân loại chênh so với baseline theo quy tắc. Expected business values lấy từ nguồn hoặc fixture độc lập. Hai lần có cùng input, event window, as-of và rule version.

**Committed-empty.** Ngày D có ba dòng, sau đó committed-empty thì vẫn ba dòng, snapshot ngày đó và dữ liệu ngoài scope giữ nguyên, receipt `SKIPPED_EMPTY`. Mixed batch vẫn ghi ngày hợp lệ. Missing/invalid không nâng watermark. Explicit removal có evidence và fixture riêng.

## 2. Regression Silver, Gold và release

| ID gốc | Case và điều kiện PASS |
|---|---|
| TC01 | Fresh bootstrap/rerun; drift type/order/nullability/partition/properties dừng trước ghi; migration nullable giữ IDs; breaking schema diễn tập shadow và rollback |
| TC02 | Committed-empty theo chính sách trên, mixed batch, retry. Explicit removal test riêng |
| TC03 | Cùng revision D1/D2, out of order, daily vs monthly, parent/child cùng observation. Unique canonical, không fan-out, ngoài scope giữ nguyên |
| TC04 | Sai checksum/count/file/schema/date hoặc bad payload. Block hoặc quarantine theo contract, cân bằng raw; không công bố lượt invalid |
| TC05 | Award 100M → 80M, lô/member rút, hủy và parent/lot overlap. Không stale; incremental = full trên mọi bảng ảnh hưởng |
| TC06 | Child-only location/lot/winner/performance, move parent và tháng/năm. Old/new scope đều đủ, tháng cũ có thể thành rỗng |
| TC07 | Revision mới về trước cũ, source version bằng nhau nhưng conflict, missing ID. Chọn theo policy có evidence và ghi issue khi mơ hồ |
| TC08 | Cùng snapshot, đổi event/as-of/rule/contract/taxonomy. Fingerprint khác sinh work và watermark đúng |
| TC09 | Append, delete-only, overwrite, compaction-only, expired snapshot hoặc ancestry lỗi. Đúng kết quả hoặc fallback pin có reason |
| TC10 | Duplicate merge input, no affected keys, cancel. Chặn bad duplicate; no-op có proof; cancel dọn scope stale |
| TC11 | VND/USD/unknown, unknown bidder vs verified zero, lot/package và consortium. Sums/counts/cohort đúng |
| TC12 | Orphan, sai FK, duplicate PK, currency/aggregate mismatch. Candidate bị dừng trước pointer |
| TC13 | Crash sau stage N, audit/refs, trước DB commit, mất ACK hoặc sau pointer. Reader thấy release đầy đủ cũ hoặc mới, retry xác minh commit |
| TC14 | Writer song song, stale generation và maintenance đồng thời, rollback trước/sau dry-run. Snapshot còn cần vẫn đọc được |
| TC15 | Trino join và cả dashboard load pin một release. Reader cũ giữ version khi pointer đổi, cache identity đúng |
| TC16 | BI import fail, user dataset ngoài ownership. Bundle trước và dataset ngoài scope giữ nguyên |
| TC17 | Fixture nhỏ, workload đại diện, full replay hai cửa sổ. Đối chiếu scope, report benchmark và ký duyệt chênh lệch |

Unit kiểm normalize, contract, metrics, dates, keys, fingerprint. Spark/Iceberg regression dùng mutation thật trong warehouse tạm. REST/S3/Postgres/Trino integration kiểm publication và recovery. Superset E2E kiểm import/filter/chart/SQL/cache trong bundle shadow. Mỗi chứng cứ lưu command, versions, fixture hash hoặc snapshot IDs, expected/observed và exit status. P0 còn XFAIL trên đường sẽ cutover thì **BLOCKED**.

## 3. Test KPI V4 từ kỳ vọng độc lập

| Spec | Fixture và expected |
|---|---|
| T01 | Một plan có hai gói 100+200, declared investment 500. Plan count 1, observed amount 300, budget thật chưa xác minh |
| T02 | Cùng notice nhiều versions và amendment. COUNTD theo notice stable, reoffer có evidence mới tăng count |
| T03 | Parent award 100 với lô 40+60, correction/remove. Disjoint scope, không double count/stale |
| T04 | A technical+financial và hai lô. Hai scope nếu hợp lệ, một participation event, một active bidder trong cả năm dù nhiều tháng |
| T05 | A thắng một lô, winner unmatched và bidder pending. Một event WON, unknown/pending ngoài mẫu WON+LOST |
| T06 | Prior A/B, older C, current A/C/D. New 1, returning 1, reactivated 1, active 3, retention 50%, chưa quay lại 1 |
| T07 | Count 1, 3, NULL. Known 2, mean 2, one=50%, ≥3=50%, coverage 2/3; zero verified riêng |
| T08 | X thắng 3 scope, Y thắng 1. HHI 6.250, CR10 100%, unknown coverage riêng |
| T09 | Baseline 100/300 và award 90/240. Weighted 17,5%, median 15%. Giữ âm và loại non-VND khỏi VND |
| T10 | 4 notice → 3 actual-open → 2 complete → 1 success. Result-without-open riêng, backlog cohort rõ |
| T11 | Award 100 với nhiều tỉnh chưa có attribution. National 100 một lần, tỉnh báo coverage multi, không nhân 100 |
| T12 | NSO 106,54 → 6,54%, `..` → NULL, giữ preliminary/estimate. Đối chiếu và replay idempotent cả 2.328 ô |
| T13 | 20 procurement rows và 1 NSO province-year. E02 đúng một dòng, không nhân GRDP/người, không đưa vùng/quốc gia vào cohort tỉnh |
| T14 | Pearson n<3, constant series, missing pairs, lag missing và boundary thay đổi. NULL hoặc loại đúng trường hợp, hiển thị n |
| T15 | Jan–Nov so prior Jan–Nov, partial 2026, VND/USD, zero denominator. Date/currency/coverage đúng |
| T16 | TC02/05/06/08/09/13/14 sau sửa logic. Incremental bằng full và reader thấy một release |
| T17 | Filter/chart/detail cả sáu tab và benchmark view/aggregate. Case thiếu nguồn hiện nhãn và coverage |

| Tab | Kiểm tương tác qua Trino và Superset |
|---|---|
| Market | Cumulative/current cards không đổi nghĩa khi lọc kỳ, geo vẫn áp dụng. YTD cùng kỳ, macro national full-year, award VND. Totals khớp detail |
| Contractor | National only, date participation nhất quán, prior full-year cho retention và prior cùng cutoff cho YoY. Kiểm cohort, intensity và wins/known |
| Competition | Actual-open date cho count. Ranking theo geo/type áp dụng đúng selector và label. CR10/HHI national theo award date |
| Efficiency | Period theo result completion. Descriptive wording, negative bins, exact median, baseline/award chung scope, ICOR full-year đủ coverage |
| Lifecycle | Period là first notice publication, pin as-of. Funnel nested, unknown/cancel/partial/result-without-open tách, age/duration đúng cohort |
| Province | Annual year và cùng geo version. 5×3 cặp pairwise valid, scatter/matrix/quadrant cùng n; lag chỉ khi có năm sau cùng boundary |

## 4. Benchmark và quyết định bảng vật lý

1. **Baseline và workload.** Pin release, ghi Spark memory/shuffle, Trino resources, cluster/file versions, SQL và filter nhất quán. Đo tối thiểu 5 lượt warm và 3 cold khi tái lập cache được, lưu kích thước mẫu. Với ứng viên dùng p95 để quyết định, chạy ít nhất 20 lượt trên cấu hình so sánh. Thử tải 1/4/8 readers hoặc workload được owner duyệt.
2. **Sáu workload.** Market daily/YTD + detail; bidder retention và outcomes; bidder distribution/CR10/HHI; savings median/currency mixes; lifecycle funnel/backlog; province correlation và annual joins. So Core/Mart views với vật lý, DM04/E01/E02 candidates, F07/F08 view với persisted. Ghi Trino p50/p95, bytes scanned, CPU/peak memory, spill/error; Spark build wall, peak RAM, shuffle, fallback/scope, số data/delete files, size distribution, storage/rewrite cost.
3. **Writer và retention.** Đo empty/mixed, append, correction/move scope, batch bận, dry-run rewrite. So full rebuild và scoped replace, MOR/COW, partition/sort candidates, 128/256/512 MiB cho file lớn trên cùng input. Đo restore/rollback và storage retention trước đề xuất compaction/expire.
4. **Ngưỡng đề xuất.** Hard gate zero OOM, silent skip, mixed release hoặc unexplained mismatch. Tăng hơn 20% median build hoặc p95 query là ngưỡng review đề xuất cần baseline và SLA chốt. Materialize khi đo được lợi ích cho SLA hoặc recovery và chi phí maintain chấp nhận được, cùng semantics và exact counts.

## 5. Nghiệm thu và điều kiện dừng

| Gate | PASS | FAIL hoặc BLOCKED |
|---|---|---|
| Correctness | Exact incremental/full cùng pins, P0 và expected fixtures đạt | FAIL khi sai invariant. BLOCKED khi thiếu stable key/scope/snapshot/workload evidence |
| Dashboard | Chart/detail/cache/label/filter cùng release, metric thiếu hiển thị đúng trạng thái duyệt | FAIL nếu trộn release hoặc gán kết quả chính xác khi thiếu chứng cứ |
| Cutover | Owner dữ liệu, BI và vận hành duyệt backup/restore, quyền, SLO/RTO/RPO, window và rollback | BLOCKED khi R3 chưa khép, ref chưa được bảo vệ hoặc chưa có người ký |
| Retention | Active/previous/in-flight/replay đọc được sau dry-run và drill; cleanup đã duyệt riêng | BLOCKED nếu refs, backup hoặc ownership chưa xác minh. Để compaction sau correctness |

Mỗi phase lưu người duyệt, scopes, snapshot/commit IDs, lệnh và ngày giờ, counts/chênh theo nguyên nhân, tests/benchmarks và PASS/FAIL/BLOCKED. [Hợp đồng KPI](TABLE_AND_KPI_CONTRACTS.md) · [G01](r3_g01_award_correction.md) · [O01](r3_o01_release_shadow.md)
