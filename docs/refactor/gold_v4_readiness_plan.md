# Gold V4 và NSO — đánh giá đầu vào và kế hoạch triển khai

**Ngày 17/12/2026 · Proposed.** Tài liệu `gold_v4_data_model_kpi_spec.md` được dùng làm đặc tả đích. Prompt nhúng của bản đặc tả là tài liệu tham khảo. Lượt này thực hiện kiểm chứng read-only, lập kế hoạch theo phase và chuẩn bị các ca nghiệm thu. Chưa chuyển model, nhập dữ liệu, triển khai dashboard hoặc sửa catalog hiện có.

Phạm vi dựa trên 48 bảng đã kiểm từ R0, [manifest vật lý và snapshot IDs](runtime/runtime_catalog.json), trạng thái Silver sau [R2](r2_silver_report.md), XLSX trong `nso_datasets.zip`, và 11 truy vấn Trino chỉ đọc trên snapshot R0. 10 truy vấn thành công. Truy vấn KHLCNT rộng ban đầu vượt giới hạn 768 MB mỗi node của Trino; mẫu giới hạn tháng 10 chạy thành công. Kết quả mẫu, query IDs, SQL và checksum workbook nằm trong [bằng chứng](runtime/gold_v4_readiness_evidence.json). Bản HTML demo được nhắc trong spec chưa có trong hai file đính kèm; đánh giá giao diện và filter dựa trên ma trận sáu tab trong spec và builder Superset hiện tại.

## Kết luận trước khi triển khai

1. **Hoàn thành R1 Gold trên 27 bảng hiện tại trước.** Ba bảng pilot là `fact_award`, `fact_award_daily`, `dim_date`. Mục tiêu là TableSpec và bằng chứng tương đương. Mô hình V4 mới bắt đầu sau khi correctness về stable keys, late/delete/correction và release-pinned serving đạt gate.
2. **Tách NSO thành luồng nhập XLSX riêng**, có thể chuẩn bị parser và fixtures song song với R1 khi owner duyệt. Dùng sáu workbook cho V4, lưu immutable theo hash/release. Ghép với procurement ở mức country-year hoặc province-year-boundary sau khi từng phía đã aggregate.
3. **Phát hành theo KPI đủ bằng chứng.** Ưu tiên Market, sau đó Competition và Efficiency mô tả. Contractor Ecosystem cần atomic bid submission và match outcome. Lifecycle cần hoàn thiện mapping và terminal scope. Tab tỉnh có thể chạy sớm với subset đã đối soát địa giới và để các chỉ tiêu chưa đủ ở trạng thái chờ.
4. **Chính sách Silver đã chốt vẫn áp dụng.** `SKIPPED_EMPTY` giữ dữ liệu và snapshot hiện hành. R3 phải phân biệt committed-empty được giữ với explicit removal có bằng chứng nghiệp vụ. Fixture chỉnh/xóa lô dùng revision được chấp nhận hoặc tombstone rõ ràng, không dùng refresh rỗng làm tín hiệu xóa.

## Bằng chứng ảnh hưởng đến hợp đồng KPI

| Phạm vi kiểm | Quan sát thực tế | Hệ quả cho V4 |
|---|---|---|
| KHLCNT tháng 10/2026, mẫu có cả `source_date` và ngày công bố trong tháng, nối exact `plan_id → source_id` | 51.306 plan source ID; 45.791 có `investTotal` dương VND và tổng giá gói dương VND liên kết trong mẫu. 25.336 bằng nhau, **20.455 khác nhau** | Hai đại lượng và phạm vi khác nhau trong dữ liệu quan sát. Giữ nguyên tên `declared_total_investment_amount`; KPI M02 dùng nhãn “Tổng giá gói quan sát thuộc KHLCNT” kèm coverage sau khi kiểm link. Budget thật chờ chứng cứ định nghĩa nghiệp vụ và đủ gói. |
| Notice và lot | Cửa sổ `source_date` 01/05–31/10 có 56.594 standard, 3.953 VK/ADB và **8.412 reoffer revisions**. Cả ba family có `original_published_at` trong mẫu | Timestamp có mặt. Cần policy gộp amendment, reoffer và ánh xạ notice → round trước khi đếm TBMT/cumulative/funnel. `notice_lot` và `package_lot` tồn tại ở Silver nhưng chưa nằm trong Gold input hiện tại. |
| Hồ sơ dự thầu | 131.631 rows `opening_submission` có contractor code, trong đó 16.970 có venture code và 125.995 có submission time. 284.457 rows lot có `submission_id` khớp theo `(source_date, revision_id, submission_id)` trong mẫu | Có dữ liệu để xây F06. Link kỹ thuật trong mẫu chưa chứng minh identity legal, round thực, lot tương đương hoặc match winner. Một bidder có thể xuất hiện nhiều phase/lô. Gold hiện chỉ đọc `opening_submission`; cần thêm `opening_phase` và `opening_lot_submission`. |
| Opening và Competition | 54.733 opening revisions trong cửa sổ `source_date` có actual-open và reported total trong mẫu; 266 đang chờ tài chính, 2.823 có collection status NULL. Gold hiện có fallback sang ngày công bố và điền 0 cho bidder count thiếu | Có thể triển khai cohort có actual-open, nhưng cần so reported/observed theo round, gộp phase, bảo toàn unknown và verified zero. Có số ở một trường chưa đủ để dùng làm mẫu số C01–C05. |
| Award và địa lý | Core award snapshot có ngày từ **16/09/2022 đến 02/11/2026**. 2022 có bốn tháng, 2023–25 có cả 12 tháng xuất hiện, 2026 có 11 tháng và tháng 11 dừng ngày 02. Năm 2024 còn 8.948 award rows có reporting geo unknown/multi, năm 2025 có 7.921 | Loại 2022/2026 khỏi đồ thị full-year mặc định. Năm có 12 tháng vẫn cần kiểm độ phủ theo cohort. Đếm distinct package trực tiếp; **CR10 cũ tính theo tiền VND**, V4 yêu cầu CR10/HHI theo **lượt trúng xác minh** toàn quốc. |
| Chênh lệch giá, theo `comparison_date_key` | 626.228 comparison scope rows trong 01/05–31/10; 580.343 eligible descriptive VND; 3.904 descriptive eligible có chênh lệch âm; **0 dòng verified** | Có basis cho descriptive smoke test, cần chọn baseline trước award và đủ scope tại package-round. Giữ số âm và kiểm tỷ lệ từ tử/mẫu. S09 verified trả NULL/coverage 0 khi chưa có bằng chứng. Không dùng scope mean làm median package-round. |
| Funnel, theo `first_notice_date_key` | 68.959 Core rounds; 54.733 có actual-open, 53.478 có complete-result date, trong đó **7.715 có complete-result date nhưng thiếu actual-open** | Không ép các outcome này vào funnel verified opened. Cần nhóm exception và coverage riêng, reduce round → một notice trước khi tính tỷ lệ hay tuổi backlog. |

Các số trên là dữ liệu kiểm tra từ baseline hiện có. Chúng không chứng minh số canonical đúng sau khi sửa G01/O01, và không dùng làm oracle duy nhất cho release mới. Mẫu KHLCNT dùng giá gói quan sát trong scope tháng, nên 20.455 chênh lệch cũng không đo ngân sách sai. Với bidder, dữ liệu opening có bốn tháng năm 2022, 12 tháng mỗi năm 2023–25 và dừng 23/11/2026 trong snapshot đã kiểm. Tab 2 phải ghi “mới quan sát” và công bố censoring/coverage.

## Profile gói NSO

Đã mở workbook bằng OOXML, đối chiếu sheet, header, số ô dữ liệu, marker missing và uniqueness theo key nguồn. So tên tỉnh với danh mục 63 tỉnh trong repo sau chuẩn hóa cách viết `TP.`, `Ð/Đ`, dấu và alias `Huế/Thừa Thiên Huế`. Đây là đối sánh tên để lập kế hoạch. Vẫn cần crosswalk versioned có chứng minh hiệu lực địa giới trước khi phục vụ.

| Workbook | Phạm vi / grain dữ liệu | Ô số / ô nguồn dự kiến | Chốt trước khi publish |
|---|---|---:|---|
| V02.63 | 2018–2025, 63 tỉnh + 6 vùng + cả nước; 2025 sơ bộ | 560/560 | Tách geo levels và giữ định nghĩa thất nghiệp trong độ tuổi; đối chiếu metadata đơn vị của release. |
| V03.10 | 2018–2025, 63 tỉnh + 6 vùng; 2024 sơ bộ, 2025 ước tính | 552/552 | Workbook ghi “Năm trước = 100” và giá so sánh 2010; map rõ series nguồn trước khi công bố GRDP real growth. Hà Nội 2024 có index 106,54 nên phép biến đổi cho 6,54% với nhãn sơ bộ. |
| V03.12 | 2018–2025, 63 tỉnh + 6 vùng; 2024 sơ bộ, 2025 ước tính | 552/552 | Workbook không ghi rõ unit/price basis. Giữ raw value và chặn chuẩn hóa/phát hành P08 cho đến khi có metadata nguồn xác nhận đơn vị và giá. |
| V03.16 | 2005, 2007–2025; quốc gia × loại chi × Giá trị/Cơ cấu; 2025 ước tính | 360/440 | 80 marker `..`, 2006 vắng trong header. Hai dòng Tổng chi và Chi đầu tư phát triển đủ trong khung workbook. Phân biệt tỷ đồng với cơ cấu %. |
| V04.02 | 2010–2025; quốc gia × Investment/GDP và ICOR; 2025 sơ bộ | 31/32 | ICOR 2010 = `..`, giữ NULL. Tỷ lệ đầu tư/GDP theo giá thực tế, ICOR giá so sánh 2010. |
| V04.08 | 2010–2025, quốc gia × 3 nguồn vốn × 4 khối cách tính; 2025 sơ bộ | 189/192 | Giữ riêng giá hiện hành, giá 2010, cơ cấu, chỉ số. Ba ô chỉ số năm 2010 thiếu. |
| V14.37 | HDI 2018–2024, 63 tỉnh + cả nước; 2024 sơ bộ | 448/448 | Ghi nhận file và hash; ngoài scope V4 theo đặc tả. |

Sáu series dùng cho V4 có **2.328 ô dự kiến, 2.244 ô số, 84 ô thiếu** và không thấy key nguồn trùng trong workbook snapshot. Một số địa danh đổi cách ghi, như Huế, và workbook 2025 vẫn liệt kê đủ 63 nhãn. Đây chưa phải bằng chứng tương thích địa giới 2025 hay dữ liệu theo hệ 34 đơn vị. Năm 2023–2024 là ứng viên khởi động cho E02 và trục thời gian full-year. Năm 2022 hiển thị partial ở phía procurement; 2025 chờ xác minh địa giới/trạng thái; 2026 chưa có NSO trong ZIP. Lag 2024→2025 chờ cùng boundary và coverage. Tách mẫu của từng cặp Pearson và công bố `n`, trả NULL nếu thiếu cặp hoặc phương sai bằng 0.

## Readiness theo sáu tab

**READY INPUT** nghĩa là đầu vào đủ để viết fixture và triển khai phần chỉ định trong shadow. **PARTIAL** cần transform/cohort mới hoặc thêm chứng cứ. **BLOCKED** chưa thể cam kết chỉ số production.

| Tab | Readiness | Nội dung triển khai đầu tiên và mục hoãn |
|---|---|---|
| **D1 Market** | PARTIAL | M01/M07 và M03/M08/M09–M11 có nguồn, cần F01/F03 canonical và policy amendment/geo. M06 cần G01 và stable disjoint scope. M02 chờ định nghĩa tổng KHLCNT, có thể phát hành observed package sum đúng nhãn. M04/M05/M12 cần exclusive state theo as-of. M13 dùng national full-year, nhãn sơ bộ và đơn vị rõ. |
| **D2 Contractor** | BLOCKED cho B01–B12 production | Làm F06 rồi DM04, grain bidder × round × scope. Event đếm bidder × package × round, cả năm phải distinct lại. B02 dùng kỳ so sánh cùng cutoff, B05 dùng prior full year theo spec. Kiểm match winner theo round/lot và consortium, giữ PENDING/UNKNOWN khỏi mẫu số win rate đã biết. |
| **D3 Competition** | PARTIAL | C01–C05/C08 có thể chạy sau F06/F07 với actual-open và known cohort. C06/C07 tái dùng nền party, nhưng tính theo award scope count của single-recipient toàn quốc; không tái dùng CR10 tiền hiện có. |
| **D4 Efficiency** | PARTIAL, S09 BLOCKED | S01–S08 xây từ package-round đủ scope, đủ baseline date/currency. S05 đọc quan sát đúng grain cho median. S09 giữ NULL. S10 dùng ICOR full-year với S04 có coverage, nhãn mô tả. |
| **D5 Lifecycle** | PARTIAL | L01/L09 có thể dùng trước sau canonical notice để hiện coverage. L02–L08 cần V03 1 dòng/notice/as-of, xác minh liên kết round và việc đủ tất cả expected terminal scopes. Report result-without-open riêng. |
| **D6 Tỉnh và phát triển** | READY INPUT cho nguồn annual, PARTIAL cho E02 | Ưu tiên P07/P09 ở địa giới tương thích; P08 chờ metadata. P02/P03 cần award/geo attribution; P04–P06 phụ thuộc D3/D4. P01 và P10–P13 tính trên phủ dữ liệu thật và cùng boundary. Chạy scatter/correlation với cặp đã có evidence và hiển thị `n`. |

## Kế hoạch từng đợt và điều kiện dừng

| Đợt | Việc thực hiện | Gate trước khi chuyển tiếp |
|---|---|---|
| **0 · Chốt các định nghĩa ảnh hưởng số liệu** | Owner review plan amount/geo, original vs amendment/reoffer, stable round/lot, bidder/consortium, terminal scope, VND và comparable price, NSO units/boundary. Chốt SUPPRESSED/NULL và coverage trên dashboard. | Fixture counts và expected values độc lập cho từng định nghĩa. KPI chưa chốt có trạng thái và nhãn rõ. |
| **1 · R1 Gold TableSpec** | Pilot `fact_award`, `fact_award_daily`, `dim_date`; sau đó 24 bảng còn lại. Giữ 10 Core/17 Mart và output hiện tại. Bảo toàn Core unpartitioned, Mart fact theo tháng, dims unpartitioned, và policy full overwrite của status. | Bootstrap/rerun PASS, metadata drift chặn trước khi ghi. So multiset cũ/mới trên 27 bảng với 12 Silver refs đã pin và event window 01/05–31/10/2026. Giữ input lookback cần thiết và cố định observation day. |
| **2 · R2/R3 hoàn tất correctness** | Chốt S02/G07 identity và ranking; ổn định award/scope/round, dependency closure child và old/new date; thay toàn bộ affected scope hợp lệ. Match rebuild và incremental. Release manifest bảo toàn refs, cho Trino đọc theo release, replay crash/lost ACK và rollback. | G01/O01 PASS, fixture chỉnh/hủy/xóa lô, late arrivals và qua tháng PASS. `SKIPPED_EMPTY` giữ data. Một reader thấy một release hoàn chỉnh, không nâng watermark lúc lỗi. |
| **3 · NSO shadow và Gold Core V4** | NSO pilot V04.02 (hai indicator, missing ICOR) rồi V03.10 (geo/year/status), sau đó bốn workbook còn lại; immutable workbook→long observations→F09. Procurement thêm F01 và F06, sửa các fact đã có theo quality gates. Có thể chuẩn bị parser/fixtures NSO song song với đợt 1. | Đối soát 2.328 ô dự kiến, hash/release replay no-op, revision cũ/mới theo năm, map geo kép tách riêng và không nhân fact. T01–T14 qua theo KPI; metric thiếu field để BLOCKED. |
| **4 · Serving và sáu tab** | Thử 11 logical contracts trên release pins. Thứ tự: Market; Competition/Efficiency; Lifecycle; Contractor sau F06; Province/E01 khi cả procurement và NSO qua. Dùng shared dims theo grain. Dashboard phiên bản thử dùng bundle Superset quản lý riêng. | Ma trận filter/type/date/currency/as-of, no fan-out, exact distinct/median và paired `n` đối soát chart/detail. 2026 partial và NSO estimate có nhãn. Không nhập bundle phá dashboard đang phục vụ. |
| **5 · Benchmark và cutover** | Đo view-first trên release pin cùng workload cold/warm. So DM04, E01, E02 theo p50/p95, bytes, build time và tài nguyên. Replay thêm cửa sổ 01/11/2025–31/10/2026 cho procurement; NSO vẫn annual. | Chỉ materialize khi benchmark và correctness đạt. R0 backup/retention, regression/recovery và rollback hoàn tất trước khi xin duyệt cutover. |

Thứ tự delivery không buộc mỗi tab có một bảng mới. Theo đề xuất, giữ các Core facts hiện có trong khi sửa correctness. Xem xét vật lý mới cho F01, F06, F09 sau khi chốt grain. E01/E02 là projection annual với grain duy nhất, ba candidates materialization là lựa chọn benchmark.

R1 Gold đã chạy pilot ba bảng và mở rộng contract tương thích sang 27 bảng. G01 PASS trên fixture Iceberg bằng rebuild từ snapshot đã pin. O01 PASS cho rebuild shadow và Trino đọc theo manifest. Mở rộng manifest sang incremental và Superset, đo chi phí fallback, rồi đối soát toàn bộ cửa sổ sáu tháng trước cutover. Dashboard final cần HTML demo hoặc duyệt ma trận tương tác Superset từ spec, metadata nguồn cho unit/basis và crosswalk NSO. [Báo cáo R1 Gold](r1_gold_report.md) · [Báo cáo G01](r3_g01_award_correction.md) · [Báo cáo O01](r3_o01_release_shadow.md)
