# R4 · Gold Mart theo kỳ và các view trạng thái

Ngày 18/12/2026. Shadow Spark trên 13 snapshot R0 tại ngày chốt 31/10/2026, múi giờ Asia/Ho_Chi_Minh. Các hàm trả DataFrame, không ghi bảng hoặc đăng ký view lâu dài. [Bằng chứng chạy](runtime/r4_dashboard_marts.json) và [chương trình kiểm tra](../../tests/validation/gold_marts_v4.py).

## Phạm vi và cách đọc

| Dataset | Khóa trong release | Lựa chọn dữ liệu |
|---|---|---|
| [DM01](../../src/procurement/gold/marts/plan_market.py) | Ngày công bố kế hoạch lần đầu × địa giới | Chỉ F01 có revision xác định. Tổng giá gói VND quan sát giữ NULL nếu không có số đủ điều kiện. Không suy ra ngân sách |
| [DM02](../../src/procurement/gold/marts/notice_market.py) | Ngày công bố TBMT lần đầu × địa giới × lĩnh vực | F03 đủ điều kiện. Vẫn đếm thông báo đã công bố rồi hủy. Giữ nhóm thiếu lĩnh vực |
| [DM04](../../src/procurement/gold/marts/bidder_activity.py) | Mã nhà thầu hoặc liên danh × tháng mở thực tế | F06 sau khi gộp giai đoạn và lô theo bidder × gói × vòng. Chỉ lấy ngày mở trong kỳ. Đếm riêng thắng, thua, chờ và chưa xác định. Tỷ lệ thắng chỉ chia cho thắng + thua, mẫu số 0 trả NULL. Đếm distinct lại khi gộp tháng |
| [V02](../../src/procurement/gold/marts/lifecycle.py) | Gói × ngày chốt | Từ tất cả gói F02 đã công bố. Chọn ngày công bố đầu tiên mới nhất trong các TBMT liên kết chính xác. Nhiều ứng viên cùng ngày giữ UNKNOWN. Không lấy ngày sửa của thông báo cũ để thay vòng mới |
| V03 | TBMT × ngày chốt | Một vòng ứng viên mỗi thông báo theo F04. Chuỗi tính theo công bố → mở thực tế → đủ kết quả → thành công. Kết quả thiếu mở giữ ở nhóm ngoại lệ. Tuổi tồn tính chênh lệch tháng lịch theo mốc công bố đầu tiên |
| V05 | Gói × vòng | Dùng F07 có khóa gói, giữ số khai báo, quan sát, lý do không xác định. Chỉ vòng thành công đạt kiểm tra mới vào C01–04. Số 0 phải có bằng chứng. Nhóm 3+ vẫn giữ số nhà thầu chính xác |

[DM03 và DM05](r4_result_market.md) dùng ngày công bố KQLCNT độc lập. [V04](r4_selection_f04_f08.md) dùng vòng đủ phạm vi và ngày kết quả. E01/E02 sau đó đã [ghép năm 2023–24](r4_annual_economy.md). Không nối chỉ số năm với dữ liệu đấu thầu sáu tháng để tính tỷ lệ cả năm.

## Đối soát

- DM01 và DM02 dùng ngày công bố đầu tiên trong 01/05–31/10/2026. DM01 có 6.435 nhóm, 262.910 kế hoạch, 2.542.776.913.336.621,751800 VND giá gói quan sát. DM02 có 14.954 nhóm, 60.194 TBMT. Khớp đối soát [F01](r4_plan_market.md) và [F03](r4_notice_market.md).
- DM04 có 63.078 khóa nhà thầu × tháng, 36.673 nhà thầu hoặc liên danh, 123.014 lượt tham dự. Ba chỉ tiêu khớp Trino. Trong đó 10.983 lượt đến từ thông báo đăng trước kỳ. 62.267 lượt thắng, 28.208 thua, 25.817 chờ, 6.722 chưa rõ. Tỷ lệ thắng 68,82% trên 90.475 lượt đã biết kết quả. Trạng thái thắng thua đối soát với F06, chưa có oracle độc lập từng nhà thầu.
- V03 theo cùng 60.194 TBMT có 52.703 mở thực tế, 43.111 đủ kết quả sau mở và 42.725 thành công. Có 43.111 thời lượng hợp lệ và 9.037 thông báo đã mở đang chờ hoàn tất. Không có thời lượng âm hoặc vi phạm thứ tự đếm. 5.180 thông báo có trạng thái chưa xác định, trong đó có thể có kết quả một phần.
- V02 có 3.038.636 khóa gói riêng từ 16/09/2022 đến hết 31/10/2026. 542.283 có bằng chứng mở của vòng hiện tại và không bị phân loại hủy. Trong 2.493.528 trạng thái UNKNOWN có 2.468.998 gói không có vòng liên kết và 762 gói có nhiều ứng viên ở ngày mới nhất. Thiếu vòng có thể do lựa chọn ngoài mạng. Không kết luận thiếu ingestion. Trường accepting trong log là số dòng được gán nhãn với danh mục trống. Hàm package_metrics trả NULL cho M04.
- V05 trong nhóm 60.194 TBMT có 49.105 khóa gói × vòng liên kết với bản ghi mở. 40.092 đủ điều kiện, trong đó 25.547 vòng có một nhà thầu. Khớp [F07](r4_selection_f04_f08.md). Không đưa các vòng thiếu khóa gói vào mẫu số.
- [SQL Trino](../../tests/validation/gold_marts_r0_trino.sql) dùng đối chứng riêng cho R0. Query DM04 `20261218_011929_00040_2ea87`, V02 `20261218_012209_00041_2ea87`, trạng thái `20261218_011700_00038_2ea87`. Đã đổi hướng join lô để tránh vượt giới hạn 768 MB. Không sửa cấu hình Trino.

**PASS kiểm thử hồi quy.** 12 test Spark V4 đạt trong 48,54 giây. [Fixture Mart](../../tests/unit/spark/gold/test_marts_v4.py) kiểm qua ranh giới tháng, hồ sơ chưa rõ kết quả, nhiều vòng cùng ngày, hủy, thiếu trạng thái nhận hồ sơ và 0 đã kiểm chứng. 574 test nhanh đạt, 71 deselected, 42 cảnh báo. Ruff src/tests, Pyright module thay đổi và git diff --check đạt. Các hàm tổng hợp M04, L05 và C01–04 kiểm trên fixture. Phép chạy lịch sử đối soát các dòng cơ sở của view.

## Điều kiện còn mở

- **BLOCKED M04 và tổng L05.** Cả hai mã trạng thái 01 và 03 đều xuất hiện cùng bằng chứng hủy. Chưa có danh mục xác nhận trạng thái nhận hồ sơ. Mặc định danh sách mã được phép rỗng. Chỉ tính nhận hồ sơ khi có mã đã xác minh, còn hạn sau cuối ngày chốt, không có mở, kết quả, hủy hoặc xung đột. Số ứng viên 0 khi chưa có danh mục không phải KPI bằng 0. L08 lúc này chỉ mô tả nhóm đã mở đang chờ.
- V02 không dựng vòng cho KQLCNT ngoài mạng. Gói thiếu vòng và gói có nhiều ứng viên cùng ngày có cột candidate_count để phân biệt. M05 chỉ xét bằng chứng mở của vòng hiện tại, loại hủy. M12 cần ghi rõ phạm vi gồm cả các gói không có TBMT liên kết. Không so sánh tổng gói với số TBMT.
- B01 trong mẫu là số nhà thầu quan sát sáu tháng. Chưa phát hành số lũy kế năm, YoY, retention hoặc nhãn lần đầu tham gia. V05 đối soát trên nhóm TBMT kỳ báo cáo để so với F07. Không suy rộng ra tất cả gói trong thị trường.
- Chưa thay bundle, scheduler, namespace, bảng hay snapshot hiện có. Rollback bằng cách ngừng dùng các phép chiếu shadow. Giữ DM04 dạng tính khi đọc cho đến khi có benchmark. Trước phát hành cần chốt mã trạng thái, quy tắc xác định vòng, coverage từng KPI, kiểm incremental và full rebuild, benchmark cùng release và kiểm phục hồi.

## Bộ nhớ khi chạy kiểm tra

Lượt chạy chung đã hoàn thành DM01, DM02, V02, V03, V05 và kiểm khóa event F06. Spark hết heap 3 GB khi tạo chuỗi mô tả kế hoạch truy vấn DM04. Đã tách DM04 sang lệnh riêng. Chọn trước những số thông báo có mở thực tế trong kỳ bằng left semi join sau khi xếp hạng toàn bộ thông báo. Vẫn kiểm package, version và ngày mở trong F04 trước khi đếm F06. Dùng localCheckpoint cho tập ứng viên và event, giải phóng các DataFrame trung gian trước khi nhóm theo tháng. Giới hạn độ dài chuỗi chẩn đoán ở session kiểm thử. Checkpoint cục bộ chỉ tồn tại trong lượt thử, không dùng để khôi phục pipeline. Lượt DM04 riêng PASS với cùng 3 GB. Số lượt, số khóa, nhà thầu, thắng và thua khớp F06 từ lượt toàn lịch sử. Có thể chạy lại riêng từng lệnh theo cùng snapshot.

## Chạy lại

Dùng JDK 21, Spark local[2], driver 3 GB, 64 shuffle partitions, PYTHONPATH=src và PYSPARK_SUBMIT_ARGS với Iceberg Spark 4.0 runtime và AWS bundle 1.10.0. Dùng catalog và credentials của môi trường chỉ đọc.

```bash
.venv/bin/python tests/validation/gold_marts_v4.py
.venv/bin/python tests/validation/gold_marts_v4.py --activity
.venv/bin/pytest -q tests/unit/spark/gold/test_{marts,notice,plan,selection,result}_v4.py
.venv/bin/pytest -q --ignore=tests/unit/spark
```
