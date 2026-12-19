# R4 · F05 theo ngày công bố KQLCNT và Gold Mart

Đợt shadow 18/12/2026. Cửa sổ 01/05–31/10/2026 theo ngày công bố, tính lại trên snapshot R0. Không ghi catalog hiện tại. Không thay đổi cách thu thập.

## Hợp đồng đã triển khai

- [Silver v2](../../tests/validation/gold_result_replay.py) đọc 184 ngày Bronze qua manifest chỉ đọc, kiểm 425.723 dòng. Chỉ lưu cục bộ ba trường mới cùng revision_id và content_hash để ghép với Silver đã pin. SHA-256 danh sách commit theo ngày là `89cba1fb6d9eb89f698f44f21c266337258be2c5361c685da7e193d3b26362c2`. Cả 425.721 revision công bố trong kỳ khớp cờ qua mạng. Hai dòng thiếu ngày đã được giải thích trong [báo cáo nguồn](r4_selection_f04_f08.md).
- [F05](../../src/procurement/gold/core/result_v4.py) chọn version hiện hành theo result_id đến ngày chốt trước khi lọc kỳ. Giữ một dòng mỗi lô của revision đã chọn, hoặc một dòng kiểm tra thiếu lô. Khóa kiểm tra trong release là result_id × award_lot_id. Dùng source_lot_id và lot_no để phát hiện phạm vi trùng. Chưa dùng ID lô phát sinh từ ordinal để nối qua revision. Không cộng chung với tập F05 theo vòng TBMT, tập đó vẫn phục vụ vòng đời và F08.
- Chỉ cộng winning_price dương theo lô có kết quả công bố, bằng chứng thắng, đơn vị VND và trạng thái lô 1 hoặc trống. Giữ quy tắc thử nghiệm chặn trên 50 nghìn tỷ hoặc trên hai lần lot_price dương. Giá gốc vẫn xem được. Không lấy tổng cha thay cho lô thiếu. Trường hợp cùng số thông báo có nhiều kết quả hiện hành được giữ riêng. Địa giới và lĩnh vực dùng ID gói duy nhất cùng mã tương thích, gói công bố không muộn hơn kết quả. Thiếu gói vẫn giữ kết quả, không nối gần đúng.
- [DM03 và DM05](../../src/procurement/gold/marts/award_market.py) là phép chiếu Spark theo release. DM03 nhóm ngày công bố × địa giới × lĩnh vực gói × tiền tệ. DM05 nhóm tháng công bố × mã người nhận duy nhất, ưu tiên mã liên danh. Một lô có nhiều người nhận khác nhau không đóng góp DM05. Đếm lượt thắng độc lập với số lô có thể tính tiền.

## Bằng chứng kiểm thử

| Kiểm tra | Kết quả |
|---|---|
| Silver v2 | PASS 362.373 ngoài mạng thiếu notify_id và 1.048 ngoài mạng có notify_id |
| F05 | PASS 425.721 kết quả, 624.980 lô, 927 dòng thiếu lô, tổng 625.907 khóa duy nhất |
| Phân loại | 593.512 có bằng chứng thắng, 26.723 thiếu người thắng, 1.768 thiếu trạng thái hợp lệ, 2.956 hủy, 925 thiếu lô sau phân loại, 23 xung đột. Mỗi dòng chỉ vào một nhóm |
| DM03 | PASS 24.952 nhóm, 579.783 lô tính được tiền. Tổng quan sát 518.476.688.754.237,490100 VND. Từng tháng khớp Trino cả số dòng, lượt thắng, số lô tính tiền và tổng VND |
| DM05 | PASS 185.554 khóa tháng × người nhận, 90.750 mã người nhận, 590.900 lượt thắng. 579.722 lượt có tiền, tổng 518.463.531.396.465,490100 VND khớp F05 có người nhận duy nhất. Không phân bổ 2.612 lượt chưa xác định một người nhận, gồm 61 lô có tiền |
| Regression | PASS 574 test nhanh, 71 deselected, 42 cảnh báo. 3 test Spark đạt trong 35,07 giây. Ruff src/tests, Pyright hai module Gold mới và git diff --check đạt |
| M06 YTD | BLOCKED thiếu tháng 1–4. Giá trị YTD là NULL. Không suy ra giải ngân hay giá trị toàn năm |

[Trino độc lập](../../tests/validation/gold_result_r0_trino.sql) chạy các truy vấn nhỏ để phù hợp giới hạn 768 MB. Hai truy vấn tiền dùng dữ liệu gốc R0 sau khi kiểm số kết quả hiện hành bằng số result_id duy nhất trong kỳ, mã lô đủ và không trùng, ngày nguồn không lệch sang nửa kỳ khác. Phép kiểm riêng cho R0 này không thay thế thuật toán chọn revision tổng quát. [Mốc tháng và query ID](runtime/r4_result_trino.json) dùng cho [kiểm tra Spark](../../tests/validation/gold_result_v4.py).

## Điều kiện phát hành

- 12 kết quả có số thông báo xung đột với lịch sử đến ngày chốt, ảnh hưởng 23 dòng. 424 dòng vượt ngưỡng so với giá lô. 35.377 dòng chưa xác định được khóa gói. Các nhóm có thể giao nhau. Chưa duyệt chính sách trạng thái lô trống, ngưỡng giá và định danh liên danh.
- Chạy lại với JDK 21, Spark local[2], driver 3 GB và 32 shuffle partitions. Đặt PYTHONPATH=src và PYSPARK_SUBMIT_ARGS với bộ JAR Iceberg Spark 4.0 và AWS bundle 1.10.0, Hadoop AWS 3.4.1 và SDK bundle 2.24.6. Dùng đường dẫn mới trong thư mục tạm cho mỗi lần replay. So SHA manifest và snapshot trước khi so sánh số liệu.
- Chưa migration hay phát hành bảng vật lý. Rollback bằng cách ngừng dùng các DataFrame shadow và giữ runner v1. Muốn phát hành cần replay đủ kỳ, kiểm thay đổi và xóa lô so với full rebuild, bảo vệ snapshot và duyệt các quy tắc trên.

```bash
.venv/bin/python tests/validation/gold_result_replay.py /tmp/r4-result-new
.venv/bin/python tests/validation/gold_result_v4.py /tmp/r4-result-new
.venv/bin/pytest -q tests/unit/spark/gold/test_{result,selection}_v4.py
```
