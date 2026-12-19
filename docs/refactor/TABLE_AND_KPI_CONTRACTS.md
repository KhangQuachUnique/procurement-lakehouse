# Hợp đồng bảng và KPI — Dashboard V4

**Bằng chứng:** 48 đối tượng vật lý và metadata đã kiểm read-only, dữ liệu VNEPS theo snapshot R0, cùng bảy workbook NSO đã đọc lại. Grain/code hiện tại thuộc inventory. Grain đích và công thức bên dưới là hợp đồng đề xuất để nghiệm thu. **Có nguồn** cho phép xây fixture/shadow, **điều kiện** còn cần transform hoặc chốt semantics, **blocked** thiếu dữ liệu hay proof quan trọng. Các trạng thái chỉ khả năng triển khai, chưa phải trạng thái phát hành dashboard. [Inventory cột, partition và lineage](table_inventory.md) · [Snapshot](runtime/runtime_catalog.json)

## 1. Bảng hiện có và hướng xử lý

### Silver — giữ vật lý 21 bảng trong migration

| Resource | Bảng và grain hiện tại | Key và downstream chính |
|---|---|---|
| Project | `project_revision` một revision, `project_location` một địa bàn của revision | `revision_id`, `location_id`; hiện Gold runtime không đọc. Giữ lineage dự án |
| KHLCNT | `plan_revision` một revision kế hoạch, `package_revision` một revision gói, `package_location` một địa bàn, `package_lot` một lô của revision gói | `revision_id` cho hai parent, `location_id`, `lot_id`; `plan_id` nối plan, xác minh namespace. Ba bảng đầu có Gold consumers |
| Notice | `notice_revision` theo revision/family, `notice_lot` theo lô, `notice_location` theo địa bàn, `notice_reoffer_submission` theo dòng chào lại | `revision_id`, `lot_id`, `location_id`, `submission_row_id`; cần map original/amendment/reoffer trước đếm TBMT, Gold chỉ đọc revision/location |
| Contract | `contract_revision` một revision hợp đồng, `contract_performance_revision` một revision đánh giá | `revision_id` cả hai, `contract_code` để liên kết. Evidence cho Savings và Lifecycle |
| Result | `result_revision` một revision kết quả, `award_lot` lô của revision, `award_contractor` dòng nhà thầu/member của scope | `revision_id`, `award_lot_id`, `award_contractor_id`; award parent theo package/notice/result mapping, tránh cộng cấp gói và lô chồng nhau |
| Opening | `opening_revision` một revision mở thầu, `opening_phase` phase, `opening_submission` hồ sơ theo phase, `opening_lot_submission` dòng hồ sơ theo lô | `revision_id`, `phase_id`, `submission_id`, `lot_submission_id`. F06 cần phase/lot hiện nằm ngoài Gold input |
| Governance | `silver_dq_issues` một issue, `silver_quarantine` một nguồn lỗi | `issue_id`, `quarantine_id`; audit theo resource/ngày/commit |

Các ID trên là khóa khai báo hoặc dùng trong pipeline. Quy tắc uniqueness toàn catalog chưa chứng minh ở S02. Kiểm `(source_date, revision_id)` cùng child provenance. Parent có thể lặp qua ngày, nên join ID đơn khi chưa chọn canonical observation có rủi ro fan-out.

### Gold Core — 10 đối tượng hiện có và ba ứng viên mới

| ID / object | Grain và key | Nguồn và quyết định |
|---|---|---|
| F01 `fact_procurement_plan` | Một plan, `plan_key` | [Shadow 6 tháng](r4_plan_market.md). Dùng plan revision và package preaggregate riêng. Lưu declared investment và observed package sum riêng |
| F02 `fact_procurement_demand` | Hiện một package, `package_key` | **KEEP**. Plan/package/location; mapping gói và ngày công bố. Không nhân plan budget qua package |
| F03 `fact_tender_notice` | Hiện `notice_business_key` theo family; đích một business notice | **KEEP**. Notice/lot/location → first-publication, amendment/reoffer theo evidence. Một notice có thể liên hệ nhiều vòng |
| F04 `fact_selection_round` | Vòng ứng viên theo TBMT | [Shadow](r4_selection_f04_f08.md). Mở thực tế và đủ phạm vi, chưa chứng minh mọi quan hệ nhiều vòng |
| F05 `fact_award` | Kết quả hiện hành × lô, giữ dòng kiểm tra thiếu lô | [F05 theo ngày kết quả](r4_result_market.md) cho Mart. [Theo vòng TBMT](r4_selection_f04_f08.md) chỉ dùng cho vòng đời và F08 |
| F06 `fact_bid_submission` | Bidder × vòng × phạm vi | [Shadow](r4_selection_f04_f08.md). Gộp phase, lượt theo bidder × gói × vòng. PENDING/UNKNOWN riêng |
| F07 `fact_bidding_competition` | Vòng có bản ghi mở | [Shadow](r4_selection_f04_f08.md). Tách reported, observed, unknown, verified zero |
| F08 `fact_savings` | Vòng TBMT × phạm vi gói hoặc lô | [Shadow](r4_selection_f04_f08.md). Giá trước quyết định, đủ phạm vi cho V04. S09 giữ NULL |
| F09 `fact_economic_indicator_yearly` | [Shadow](r4_nso_silver_v2.md) geo × year × indicator × breakdown × basis cho một release hiệu lực | **ADD** từ Silver NSO. Release/status/units/version giữ provenance. Không chia annual thành monthly |
| `dim_package`, `dim_scope` | `package_key`, `scope_key` | Giữ identity/drilldown, tránh copy measure từ F02. Scope ổn định cần lot/round evidence |
| `bridge_location` | `location_set_key × geography_key × location_type` | Giữ quan hệ đa trị. Attribution V4 chọn single reporting geo có bằng chứng, multi/unknown tách coverage |
| `bridge_party_member` | `party_key × member_party_key` | Giữ consortium/member. Thêm logic `vw_award_recipient` 1 canonical recipient outcome đủ chuẩn, không nhân tiền qua member |

Conformed dimensions ưu tiên `dim_date` theo ngày, `dim_geography` theo geo × level × boundary version, `dim_package_type` theo taxonomy, `dim_party` theo canonical legal/bidding entity, `dim_currency` theo code và `dim_economic_indicator` theo definition version. Reuse `dim_sector` khi xác minh cùng nghĩa package type. Giữ `dim_procurement_method`, `dim_value_band`, `dim_duration_metric` và `dim_progress_status` cho consumer hiện tại, rồi đánh giá view hoặc enum theo usage. Tên Core legacy không có catalog table gồm bảy base dimensions và `gold_quality_issue`, `bridge_round_document`, `bridge_evidence`, `gold_input_manifest`. Không có migration dữ liệu cho 11 tên này.

### Gold Mart — 17 đối tượng hiện tại và 11 hợp đồng V4

| Legacy hiện có | Grain hiện tại | Hướng V4 sau gate |
|---|---|---|
| `fact_demand_daily`, `fact_notice_daily`, `fact_award_daily` | Ngày × nhóm geo/sector × band/method/family/currency tùy fact, PK `group_key` | Giữ compatibility. Demand dựa F02, V4 dùng DM01/02/03 thay thế nhu cầu theo dashboard |
| `fact_savings_daily`, `fact_bidding_competition_daily` | Ngày × geo/sector/method/band, savings thêm currency, PK `group_key` | V04/V05 view-first, aggregate nếu đo được lợi ích. Median/phân bố cần đủ dữ liệu gốc |
| `fact_supplier_daily` | Ngày × geo × sector × currency × party × allocation state | DM05 đếm verified award scope. Retention dùng F06/DM04 |
| `fact_status_daily`, `fact_duration_daily` | As-of ngày × status × sector; duration ngày × sector × method × metric | V02/V03 ưu tiên current snapshot và cohorts. Giữ compatibility nơi còn reader |
| 9 dims hiện tại | `dim_date(date_key)`, `dim_sector(sector_key)`, `dim_geography(geography_key)`, `dim_value_band(band_key)`, `dim_currency(currency_key)`, `dim_procurement_method(method_key)`, `dim_duration_metric(metric_key)`, `dim_party(party_key)`, `dim_progress_status(status_key)` | Share các conformed dims. Giữ alias/compatibility đến khi đối chiếu dependency Power BI và Superset |

| Dataset V4 | Grain | Nguồn / mặc định vật lý |
|---|---|---|
| DM01 `vw_market_plan_daily` | ngày plan × geo | [DM01 shadow](r4_dashboard_marts.md) |
| DM02 `vw_market_notice_daily` | ngày first-publication × geo × bid_field | [DM02 shadow](r4_dashboard_marts.md) |
| DM03 `vw_market_award_daily` | ngày publication × geo × bid_field × currency | [F05 shadow, view](r4_result_market.md) |
| V02 `vw_package_status_current` | package × as-of | [V02 shadow](r4_dashboard_marts.md), M04 chờ mã trạng thái |
| DM04 `fact_bidder_activity_monthly` | canonical bidder × tháng mở thực tế | [DM04 shadow](r4_dashboard_marts.md). Tính distinct kỳ dài trực tiếp từ set |
| V05 `vw_competition_round` | package-round | [V05 shadow](r4_dashboard_marts.md) |
| DM05 `vw_supplier_award_monthly` | canonical recipient × award month | [F05 + recipient shadow, view](r4_result_market.md) |
| V04 `vw_savings_package_round` | package × round đủ scope | F08 + F05 theo vòng TBMT, view |
| V03 `vw_notice_lifecycle_current` | notice × as-of | [V03 shadow](r4_dashboard_marts.md), tổng L05 chờ M04 |
| E01 `fact_national_economy_yearly` | country × year | [E01 shadow 2023–24](r4_annual_economy.md), so sánh theo năm |
| E02 `fact_provincial_development_yearly` | province × year × boundary_version | [VN_34 và replay VN_63](r4_vn34.md), khóa khác hệ tách biệt |

## 2. NSO — xác minh file nguồn trực tiếp

| Workbook/sheet, range | Grain và coverage | Ô số / dự kiến; quyết định |
|---|---|---|
| V02.63, `A1:I73` | geo × năm 2018–25, 63 tỉnh + 6 vùng + cả nước | 560/560. Thất nghiệp trong độ tuổi; 2025 sơ bộ. Giữ geo level |
| V03.10, `A1:I72` | geo × năm 2018–25, 63 tỉnh + 6 vùng | 552/552. Index giá so sánh 2010, năm trước = 100. Hà Nội 2024 index 106,54 → 6,54%, sơ bộ. 2025 ước tính |
| V03.12, `A1:I72` | geo × năm 2018–25, 63 tỉnh + 6 vùng | 552/552. Giữ raw. P08 ước tính riêng, chờ xác nhận cơ sở giá |
| V03.16, `A1:V25` | country × năm × loại chi × giá trị/cơ cấu, 2005 và 2007–25 | 360/440. 80 `..`, 2006 không có cột. Giữ giá trị tỷ VND khác cơ cấu %. 2025 ước tính |
| V04.02, `A1:C19` | country × năm 2010–25 × hai chỉ tiêu | 31/32. ICOR 2010 NULL, 2025 sơ bộ. Đầu tư/GDP theo giá thực tế, ICOR theo giá so sánh 2010 |
| V04.08, `A1:E67` | country × năm 2010–25 × 3 nguồn vốn × 4 khối | 189/192. Ba ô index 2010 thiếu. Tách nominal, constant 2010, cơ cấu và index. 2025 sơ bộ |
| V14.37, `A1:H67` | HDI 2018–24, 63 tỉnh + cả nước | 448/448, ngoài V4. 2024 sơ bộ |

Sáu file V4 có 2.328 ô dự kiến, 2.244 ô số, 84 ô thiếu và 0 key nguồn trùng. Link tên tỉnh với danh mục 63 tỉnh đã kiểm alias và dấu. Thành công ở cấp tên chưa chứng minh tương thích địa giới 2025+. Cần versioned crosswalk có ten/code/effective dates và mapping quality. [Bằng chứng workbook và truy vấn](runtime/gold_v4_readiness_evidence.json)

## 3. Hợp đồng 65 KPI

Quy ước chung. Filter và cohort trước aggregate. COUNTD chính xác; rate = 100 × tử/mẫu nếu mẫu dương, NULL khi thiếu. YTD so cùng cutoff và coverage. Cumulative theo coverage start đến published as-of. Giá dùng VND hợp lệ với evidence, lưu DECIMAL và chuyển đơn vị hiển thị ở serving. Missing, verified zero, unknown, prelim/estimate và suppressed được giữ riêng. KPI ID S01–S10 ở Tab 4 độc lập với audit ID S01–S03.

### Market · 13

| ID | Công thức và date role | Khả thi |
|---|---|---|
| M01 | COUNTD plan từ coverage start theo first plan publication | [F01 shadow](r4_plan_market.md), chờ duyệt identity và geo |
| M02 | SUM ngân sách plan đã chứng minh hoặc SUM giá gói quan sát theo plan, nhãn và coverage riêng | Budget blocked. Giá gói quan sát có nguồn với linkage |
| M03 | COUNTD notice first-publication tích lũy | [F03 shadow](r4_notice_market.md), chờ duyệt nhóm TBMT |
| M04 | COUNTD package current ACCEPTING_BIDS có deadline hợp lệ tại as-of | Điều kiện V02, loại canceled |
| M05 | COUNTD package có verified actual open ở current round | Điều kiện V02. Result complete chỉ tính khi có actual-open evidence |
| M06 | SUM award VND hiệu lực, disjoint scope tại award publication YTD | [DM03 khớp 6 tháng](r4_result_market.md). Chờ đủ YTD và xác nhận quy tắc scope |
| M07 | M01 giới hạn YTD | F01 shadow, chặn YTD thiếu đầu năm |
| M08 | M03 giới hạn YTD | F03 shadow, chặn YTD thiếu đầu năm |
| M09 | YoY M07/M08/M06 cùng cutoff, cohort và coverage | Điều kiện các KPI gốc và prior dương |
| M10 | Share count notice hoặc SUM award VND theo type, mẫu số cùng population | Điều kiện taxonomy và unknown bucket |
| M11 | Xếp hạng vùng/tỉnh theo M08 hoặc M06 và share cùng mẫu số | Điều kiện single reporting geo và coverage |
| M12 | COUNTD package current unknown/other, canceled hiển thị riêng | Điều kiện V02 |
| M13 | E01 macro quốc gia/năm và M06 full-year hiển thị cạnh nhau | [Đã ghép hai năm](r4_annual_economy.md). Chờ kiểm cơ sở giá. Không công bố tỷ lệ giải ngân |

### Contractor ecosystem · 12

Toàn quốc. A là set bidder đã biết qua cutoff của năm được chọn, P là set bidder của prior full year, H là lịch sử quan sát trước prior year. Event grain bidder × package × round. Đề xuất MVP dùng ngày actual-open đã xác minh làm ngày quan sát participation và ghi nhãn rõ, chờ chứng minh submission timestamp đủ coverage nếu muốn đổi date role. Cả nhóm **blocked production** cho tới khi F06 có khóa, match winner và coverage. Silver có 131.631 submission rows mang contractor code và 284.457 lot rows nối được submission ở mẫu kỹ thuật.

| ID | Công thức | Điều kiện riêng |
|---|---|---|
| B01 | Số phần tử A | Dedup phase/lô/cohort |
| B02 | YoY B01 với prior cùng cutoff | Coverage cả hai kỳ |
| B03 | A trừ tất cả bidder đã quan sát trước năm hiện tại | Nhãn “mới quan sát”, left censoring |
| B04 | Số bidder trong A ∩ P | Prior full-year |
| B05 | B04 / số bidder P | Label YTD return trên prior full cohort |
| B06 | Số bidder trong (A trừ P) ∩ H | Lịch sử đủ coverage |
| B07 | COUNTD participation event | Một bidder một lần trong cùng package-round |
| B08 | COUNTD participation event trúng có match outcome | Ít nhất một scope eligible, tối đa một thắng/event |
| B09 | B08 / số event WON+LOST | Tách PENDING/UNKNOWN, có coverage known-result |
| B10 | Active ở năm t trong cohort first-observed / size cohort | Năm cuối YTD, năm trước cohort NULL |
| B11 | Phân bố số bidder theo số participation 1/2–5/6–10/11+ | Group theo bidder trước khi bin |
| B12 | Số bidder trong P trừ A | Chưa quay lại trong kỳ quan sát |

### Competition · 8

| ID | Công thức | Khả thi |
|---|---|---|
| C01 | SUM known bidder count / COUNTD vòng eligible | Điều kiện F07 actual-open, successful cohort |
| C02 | Vòng đúng 1 bidder / vòng known | Điều kiện verified distinct |
| C03 | Vòng từ 3 bidder / vòng known | Điều kiện verified distinct |
| C04 | COUNTD vòng approved known | Điều kiện eligibility và count |
| C05 | Histogram count exact, verified zero riêng | Điều kiện unknown coverage riêng |
| C06 | Lượt thắng của 10 recipient lớn nhất / tổng lượt thắng đủ chuẩn | Điều kiện single verified recipient, COUNTD award scope toàn quốc theo award publication |
| C07 | SUM bình phương phần trăm share lượt thắng của từng recipient | Điều kiện C06 cohort, thang 0–10.000 |
| C08 | Known round / eligible result round và single recipient / eligible award | Điều kiện báo hai coverage riêng |

### Efficiency · 10

V04 dùng package-round hoàn chỉnh, baseline dương, VND, cùng basis và disjoint scopes. Kỳ theo publication hoàn thành kết quả. Baseline snapshot sáu tháng có 580.343 descriptive eligible VND và 3.904 chênh lệch âm, 0 verified.

| ID | Công thức | Khả thi |
|---|---|---|
| S01 | SUM matched baseline | Điều kiện V04 đủ expected scope |
| S02 | SUM matched award trên cùng tập S01 | Điều kiện V04 |
| S03 | S01 − S02, giữ âm | Điều kiện S01/02 |
| S04 | (S01 − S02) / S01 | Điều kiện mẫu số dương, descriptive |
| S05 | Trung vị chính xác của rate mỗi package-round | Điều kiện đọc detail đầy đủ |
| S06 | COUNTD valid round | Điều kiện label gói-vòng |
| S07 | S04 theo bins bidder, join F07 1:1 | Điều kiện C01–C05 và coverage unknown |
| S08 | Phân bố rate theo bins <0, 0–<3, 3–<5, 5–<7, 7–<10, ≥10 | Điều kiện V04 exact bins |
| S09 | SUM verified saving và tỷ lệ coverage verified | **Blocked**, trả NULL và coverage nếu thiếu thuế/giá/basis |
| S10 | ICOR quốc gia full-year vs S04 full-year | [Đã ghép E01 2023–24](r4_annual_economy.md). So sánh mô tả |

### Lifecycle · 9

V03 reduce về một notice ở published as-of, cohort first notice publication. Snapshot có 7.715 Core rounds complete-result date thiếu actual-open, báo exception riêng.

| ID | Công thức | Khả thi |
|---|---|---|
| L01 | COUNTD notice cohort | Có nguồn sau canonical |
| L02 | L01 có verified actual-open ở round liên kết | Điều kiện map notice-round |
| L03 | L02 đủ mọi expected scope terminal và publication evidence | Điều kiện scope completeness |
| L04 | L03 có ít nhất một scope thành công eligible | Điều kiện canceled-only loại riêng |
| L05 | Accepting hoặc opened chưa complete, còn hiệu lực tại as-of | Điều kiện subtype và unknown coverage |
| L06 | SUM ngày không âm first notice → complete result / số valid events | Điều kiện hai mốc verified |
| L07 | L03 / L01 cùng cohort | Điều kiện L03 và mẫu số dương |
| L08 | Tuổi backlog từ first publication, bins tháng 0–2/3–5/6–11/12+ | Điều kiện L05, split accepting/waiting |
| L09 | Counts unknown mapping, result thiếu mở, partial, cancel và thiếu duration | Có nguồn sau canonical; đối soát classes |

### Province & development · 13

E02 ghép theo province × year × boundary_version. [Shadow VN_34](r4_vn34.md) quy đổi 63 tỉnh về 34 trước tổng hợp. [Bản mốc 2020](r4_vn34_2020.md) đã kiểm đủ 102 khóa cho 2023–2025. Vẫn giữ cách đọc sáu workbook để đối soát VN_63 và 11 tỉnh không sáp nhập. 2022 và 2026 chưa đủ năm.

| ID | Công thức | Khả thi |
|---|---|---|
| P01 | COUNTD tỉnh trong cohort, pair n riêng | Điều kiện E02/crosswalk |
| P02 | SUM award VND eligible theo single province | Điều kiện F05 và geo. Multi/unknown tách coverage |
| P03 | COUNTD package có award thành công theo tỉnh/năm | Điều kiện F05. Không cộng distinct theo tháng |
| P04 | S04 theo tỉnh/năm | Điều kiện V04 |
| P05 | C01 theo tỉnh/năm | Điều kiện F07 |
| P06 | C02 theo tỉnh/năm | Điều kiện F07 |
| P07 | V03.10 index − 100 (%) | VN_34 trực tiếp 11 tỉnh. Ước tính 23 đích từ tổng GRDP thực nối chuỗi theo mốc 2020 |
| P08 | V03.12 GRDP/người | Ước tính bằng trọng số V02.01. **BLOCKED** công bố theo giá hiện hành |
| P09 | Thất nghiệp trong độ tuổi (%) | PL.V02.31 trực tiếp cho 34 tỉnh. V02.63 dùng riêng với VN_63 |
| P10 | AVG không trọng số trên tỉnh có giá trị P07/P08/P09 | Điều kiện từng Y, nhãn bình quân tỉnh |
| P11 | Pearson pairwise X(P02–P06), Y(P07–P09), n≥3 và hai phương sai dương | Điều kiện từng cặp và đủ coverage; công bố n |
| P12 | Nhóm theo median X/Y của cùng cặp, high nếu ≥ median | Điều kiện cohort P11; giữ nhãn trục trung tính |
| P13 | Pearson X(t) vs Y(t+1), cùng tỉnh và boundary, n≥3 | Điều kiện lag đủ năm và phương sai dương; thiếu năm sau trả NULL |

Các bộ lọc và label đặc biệt của sáu tab được nghiệm thu tại [kế hoạch migration](MIGRATION_AND_ACCEPTANCE_PLAN.md). Giữ versioned KPI ID và expected fixture độc lập trước khi phát hành số liệu.
