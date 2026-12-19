# R4 · Vòng lựa chọn, kết quả, tham dự, cạnh tranh và chênh lệch giá

Ngày 18/12/2026. **Phạm vi kiểm thử là 60.194 TBMT công bố lần đầu từ 01/05 đến 31/10/2026.** Các sự kiện mở thầu, công bố kết quả và giá đối chiếu được xét đến hết ngày 31/10 theo giờ Việt Nam. Đây là phép tính lại trên snapshot R0. Không có chứng cứ mọi dòng đã được thu thập đúng tại ngày chốt.

## Phạm vi và quyết định cần duyệt

**1. Cần tách báo cáo theo ngày công bố kết quả khỏi vòng đời TBMT.** [SQL độc lập](../../tests/validation/gold_selection_r0_trino.sql) đếm 425.721 dòng kết quả công bố trong kỳ trên Silver. Chỉ 45.993 dòng thuộc nhóm TBMT nói trên. Các nhóm sau cộng lại đúng 425.721.

| Nhóm kết quả | Dòng |
|---|---:|
| TBMT công bố lần đầu trong kỳ | 45.993 |
| TBMT có ngày gốc trước tháng 5 | 9.723 |
| CGTTRG | 7.493 |
| TMT | 139 |
| Không có notify_no tương ứng trong notice_revision | 362.373 |

### Kiểm tra chéo KQLCNT từ Bronze ngày 18/12/2026

**PASS đối soát nguồn** cho kỳ công bố kết quả 01/05–31/10/2026. Trong 362.373 kết quả không khớp bất kỳ thông báo nào theo `notify_no`, tất cả đều có `isInternet=0` và `notifyId` trống tại chính payload kết quả. Không có bản ghi mở thầu khớp theo số hoặc thông báo khớp theo `bid_id → package_id` trên toàn snapshot. Dữ liệu ủng hộ giải thích nghiệp vụ về lựa chọn ngoài mạng. Chưa thể xác định nghĩa vụ đăng tải hay chứng minh mọi thông báo đều được thu thập. Bộ lọc [thông báo](../../src/procurement/ingestion/sources/muasamcong/notify_contractor/resource.py) loại caseKHKQ=1, còn [kết quả](../../src/procurement/ingestion/sources/muasamcong/contractor_result/resource.py) dùng publicDateKqlcnt và stepCode riêng.

| Thông báo trong Silver | Qua mạng | Không qua mạng | Có notifyId tại Bronze |
|---|---:|---:|---:|
| TBMT | 54.671 | 1.045 | 55.716 |
| CGTTRG | 7.493 | 0 | 7.493 |
| TMT | 136 | 3 | 139 |
| Không khớp | 0 | 362.373 | 0 |

- Trong nhóm không khớp, 339.246 chỉ định thầu rút gọn (CDTRG, 93,62%), 12.757 LCNT_DB, 6.100 CDT, 3.120 TTH, 572 MSTT và 578 hình thức khác. Có 284.125 mã IB và 78.248 mã DC. Không suy ra có TBMT từ tiền tố IB hoặc chỉ từ việc có notifyNo.
- Đến 31/10, 344.107 nối chính xác một gói theo bid_id → source_id. Cả mã gói, mã kế hoạch, cờ qua mạng và hình thức đều nhất quán với nguồn kết quả. Trong 18.266 còn lại, dò cả snapshot theo cặp mã gói và kế hoạch tìm thấy 16.769 ứng viên đơn khác ID, gồm 4 ứng viên có cờ qua mạng trái với kết quả. Còn 1.497 chưa có ứng viên. Chỉ dùng để chẩn đoán. Nhóm này khác 4.462 TBMT của F03.
- [SQL kiểm tra](../../tests/validation/gold_result_coverage_r0.sql) chạy trên snapshot R0. Các query Trino theo thứ tự có hậu tố 005242_00012, 005244_00014, 005313_00015, 005314_00016, 005316_00017, 005417_00019 giữa tiền tố 20261218_ và đuôi _2ea87. Đã kiểm riêng không có thông báo khớp nhưng thiếu loại (005317_00018).
- Đọc 184 manifest đã publish của contractor_result theo source_date cùng kỳ, 425.723 dòng Parquet. Đối chiếu trong bộ nhớ kết quả truy vấn cuối bằng bộ (result_id, result_version, notify_no) với (id, resultVersion dạng chuỗi, notifyNo) tại bideContractorInputResultDTO. Đếm isInternet, sự hiện diện của notifyId và bidForm. Khớp đủ 425.721 khóa duy nhất. Hai dòng Bronze còn lại ngày nguồn 16/09 thiếu publicDate và thiếu thành phần khóa, ngoài tập đối chiếu. Manifest Bronze dùng phiên bản hiện hành khi chạy, chưa lưu danh sách commit để tái lập bất biến.

**Đề xuất F05** giữ riêng isInternet, bidForm và notifyId từ kết quả ở Silver shadow. Lấy kết quả làm gốc theo ngày công bố, phân biệt kết quả với từng lô trúng, chỉ liên kết vòng khi đủ khóa. Giữ 1.048 kết quả ngoài mạng có thông báo trong quan hệ tương ứng. Theo dõi riêng ca có notifyId hoặc qua mạng nhưng không tìm thấy thông báo. Không gán số nhà thầu bằng 0, tạo vòng giả hay cộng thêm vào F05 cũ. **M06 toàn thị trường BLOCKED** đến khi đối soát trạng thái, phạm vi, tiền tệ và tránh đếm trùng. Lần kiểm tra này chỉ đọc, chưa thay đổi schema hoặc dữ liệu.


**2. Khóa gói và vòng.** Đang thử một vòng ứng viên cho mỗi TBMT có family và business number. Ghép mở thầu và kết quả khi khớp số thông báo, phiên bản và ID gói của thông báo. Nhiều ứng viên không phân định được thì đánh dấu xung đột. Cần bằng chứng cho nhiều vòng cùng TBMT, thay đổi result_id, đổi gói và xóa lô. Trong [4.462 TBMT không khớp gói kế hoạch](r4_notice_market.md), 3.904 khớp duy nhất theo mã gói và cùng mã kế hoạch, 558 chưa có ứng viên. Đề xuất chỉ dùng khóa bổ sung sau khi xác minh lịch sử. Những dòng thiếu package_key không vào lượt tham dự theo gói, KPI cạnh tranh và V04.

**3. Kết quả và liên danh.** Hiện chỉ công nhận trạng thái công bố với bằng chứng thắng. Silver có trường hợp thiếu mã trạng thái lô. Shadow cho phép lô thiếu trạng thái khi có winner và trạng thái cha hợp lệ. Cần duyệt bảng mã trạng thái lô, xác định gói không chọn được người thắng và tính ổn định của mã liên danh. Không tách số tiền cho từng thành viên. Chưa đủ cơ sở xem lượt quan sát là hồ sơ được chấp nhận hoặc xác định mọi trường hợp thua.

**4. Tiền và chênh lệch.** Không suy ra tiền tệ của lô từ tiền tệ gói. Trong mẫu source_date sáu tháng, 221.493 dòng notice_lot đều thiếu currency. Cần xác minh đơn vị từ payload trước khi mở rộng so sánh lô. Đề xuất rà soát riêng 10 dòng giá cao hơn hai lần giá tham chiếu, giữ raw và loại khỏi tổng đủ điều kiện. Không tự sửa chữ số. Chưa chứng minh cơ sở thuế và thương mại tương đương nên S09 để NULL.

## Triển khai

- [Điểm vào](../../src/procurement/gold/core/selection_v4.py) đòi đủ 11 snapshot. Dùng Spark session riêng. Đọc F03 theo ngày đầu tiên rồi mới lọc kỳ. Các bước trung gian được giữ trong cache trong thời gian chạy, dọn khi kết thúc. Không thêm bảng vật lý.
- [F04, F05 và F08](../../src/procurement/gold/core/rounds_v4.py) kiểm tập lô theo mã trên revision thông báo. Chỉ tính hoàn thành khi đủ toàn bộ phạm vi và trạng thái cuối. Lô và tổng cha không cộng chung. Khóa award theo vòng × phạm vi, không dùng revision hoặc người nhận. Chọn giá từ bản TBMT gần nhất có ngày trước cả ngày quyết định nếu biết và ngày công bố kết quả. Bản cùng ngày thiếu thời gian chính xác bị loại. V04 chỉ giữ gói-vòng mà mọi phạm vi đều so sánh được.
- [F06 và F07](../../src/procurement/gold/core/submissions_v4.py) dùng ngày mở thực tế, tách namespace mã liên danh và tổ chức, gộp kỹ thuật và tài chính. Lượt tham dự thu về bidder × package × round. Thắng ít nhất một lô chỉ đếm một lượt thắng. Chưa có kết quả giữ PENDING, thiếu bằng chứng giữ UNKNOWN. Chỉ coi số nhà thầu bằng 0 khi nguồn khai báo 0, thu thập hoàn tất, có bằng chứng danh sách rỗng và không có bidder quan sát. Không dùng lịch mở dự kiến làm ngày tham dự.

## Kết quả nghiệm thu

**PASS trên shadow cho nhóm TBMT.** [Bằng chứng từng bảng và snapshot](runtime/r4_selection_v4.json). Cả tám DataFrame có số khóa phân biệt bằng số dòng. Không phát hiện thời lượng âm, tiền hủy lọt vào tổng VND, bidder chưa rõ vào mẫu số C01 hoặc tiết kiệm xác minh giả.

| Fact | Grain thử nghiệm | Kết quả |
|---|---|---|
| F04 | Một vòng ứng viên mỗi TBMT | 60.194 vòng, 52.703 mở thực tế, 45.993 ghép kết quả, 44.427 có đủ phạm vi kết thúc. 42.725 vòng thành công đúng trình tự. |
| F05 | Vòng × gói hoặc lô | 116.910 dòng, 106.810 có bằng chứng thắng, 97.389 đủ điều kiện tiền VND, 6.385 thiếu khóa gói. 106.783 liên kết người nhận duy nhất. |
| F06 | Nhà thầu × vòng × phạm vi | 272.050 dòng. 105.897 thắng, 29.513 thua, 97.540 chờ, 39.100 chưa rõ. Sau khi yêu cầu khóa gói và gộp lô còn 112.031 lượt, 56.136 lượt thắng. |
| F07 | Vòng có bản ghi mở thầu | 49.691 vòng khớp số khai báo và quan sát, 3.012 thu thập chưa hoàn tất hoặc thiếu trạng thái. 40.092 vòng đủ điều kiện thử nghiệm, 25.547 vòng có một nhà thầu. |
| F08 | Cùng phạm vi F05 | 33.197 phạm vi có giá so sánh, 5.844 bị chặn trực tiếp do thiếu bằng chứng tiền tệ, 2 thiếu mốc giá trước quyết định. V04 còn 31.373 gói-vòng, 639 chênh lệch âm. |

Phân loại F04 loại trừ lẫn nhau gồm 42.725 thành công, 831 có kết quả thành công thiếu mở thực tế, 1.118 hủy, 1.565 kết quả chưa đầy đủ, 7.483 đã mở chưa có kết quả và 6.472 chưa rõ. Có 1.702 lần mở sau ngày chốt được loại từ đầu. Không coi nhóm 6.472 là đang nhận thầu.

Spark và Trino cùng tính được **213.915.864.997.204,220000 VND** giá tham chiếu và **205.358.689.393.081,192000 VND** giá trúng trên tập V04. Chênh lệch **8.557.175.604.123,028000 VND**, tương đương 4,0003% theo tỷ số hai tổng. Không suy rộng ra toàn thị trường hoặc gọi đây là tiền tiết kiệm ngân sách.

Các query Trino ngày 18/12/2026 theo thứ tự trong file SQL gồm `20261218_004212_00000_2ea87`, `20261218_004214_00001_2ea87`, `20261218_004216_00002_2ea87`, `20261218_004232_00003_2ea87`, `20261218_004429_00004_2ea87`, `20261218_004503_00005_2ea87`, `20261218_004530_00006_2ea87`. Đối soát tổng độc lập cho số kết quả, mở thầu, số phạm vi, số bidder khớp và V04. Không tuyên bố đã xác minh độc lập từng mã liên danh hay kết quả thắng thua.

## Kiểm thử, migration và rollback

- PASS 574 test nhanh, 71 deselected, 42 cảnh báo. 7 test Spark V4 đạt trong 41,73 giây. [Fixture F04–F08](../../tests/unit/spark/gold/test_selection_v4.py) kiểm hai giai đoạn, nhiều lô, tổng cha, thiếu lô, giá âm theo nghĩa chênh lệch, ngoài thời gian, giá bất thường, hủy, USD, thiếu dữ liệu và số 0 có bằng chứng. Ruff toàn src/tests, Pyright module mới và git diff --check đạt.
- [Chương trình chạy lại](../../tests/validation/gold_selection_v4.py) dùng JDK 21, Spark local[2], driver 3 GB, 32 shuffle partitions. Cấu hình PYSPARK_SUBMIT_ARGS với Iceberg runtime cho Spark 4.0 và AWS bundle 1.10.0. Kết quả là bằng chứng correctness, chưa phải benchmark scheduler.
- **BLOCKED phát hành production** cho đến khi xác minh các nhóm trên, kiểm cùng kỳ theo ngày kết quả, parity incremental với full rebuild, bảo vệ snapshot và kiểm tra recovery. Giữ runner cũ. Chưa migration dữ liệu, chưa nối scheduler. Rollback bằng cách dừng đường đọc shadow. Không cần khôi phục hay xóa bảng.

```bash
.venv/bin/pytest -q --ignore=tests/unit/spark
.venv/bin/pytest -q tests/unit/spark/gold/test_{plan,notice,selection}_v4.py
PYTHONPATH=src .venv/bin/python tests/validation/gold_selection_v4.py
```

### Silver KQLCNT v2 shadow

**PASS unit** ngày 18/12/2026. `CONTRACTOR_RESULT_V2_SHADOW` thêm ba cột nullable cuối result_revision gồm notify_id, is_internet và bid_form. Đọc trực tiếp DTO, giữ NULL khi thiếu hoặc cờ không hợp lệ. Registry mặc định giữ v1. Hai test Spark đạt trong 26,73 giây với `pytest -q tests/unit/spark/test_remaining_resources_transform.py -k contractor_result`. Ruff và git diff --check đạt. Chưa backfill, chưa thay đổi bảng hoặc liên kết gói. Đã [replay ba trường v2 và đối soát F05 theo kết quả](r4_result_market.md). Có thể tiếp tục dùng v1 mà không cần rollback dữ liệu.
