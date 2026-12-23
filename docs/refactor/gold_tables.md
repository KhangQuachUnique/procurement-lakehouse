# 14 bảng Gold phục vụ dashboard · 23/12/2026

[Dashboard chính 27](http://127.0.0.1:8088/superset/dashboard/27/) đọc thẳng 14 bảng trong `gold.mart` qua Trino. Cả 14 đều là bảng Iceberg, không có view. Dữ liệu đi theo một chiều: Silver → fact và dim → mart → dashboard. Mart chỉ tính từ bảng Gold, không đọc Silver.

## Các bảng

| Bảng | Một dòng là | Dùng để |
|---|---|---|
| `dim_date` | Một ngày | Lọc và gộp theo tháng, năm |
| `dim_geography` | Một địa bàn (cả nước, 34 tỉnh, liên tỉnh, chưa xác định) | Vùng, tỉnh |
| `dim_sector` | Một lĩnh vực | Tên lĩnh vực mua sắm |
| `dim_procurement_method` | Một hình thức lựa chọn nhà thầu | Tên hình thức |
| `fact_procurement_plan` | Một kế hoạch | Số kế hoạch và giá trị dự kiến |
| `fact_tender_notice` | Một vòng mời thầu của gói | Cạnh tranh, tiết kiệm, thời gian từng bước |
| `fact_award` | Một phần trúng thầu | Số gói trúng, giá trị trúng |
| `fact_bidder_monthly` | Một nhà thầu × tỉnh × tháng mở thầu | Lượt dự, thắng, thua. Đếm nhà thầu không trùng |
| `fact_economic_indicator` | Một chỉ số × địa bàn × năm | GRDP, việc làm, vốn đầu tư, dân số, diện tích |
| `mart_national_monthly` | Một tháng | Tổng cả nước theo tháng |
| `mart_national_yearly` | Một năm | Tổng cả nước theo năm, kèm chỉ số vĩ mô |
| `mart_province_yearly` | Một tỉnh × năm | Đấu thầu và kinh tế địa phương. Đầu vào của K-Means |
| `mart_bidder_retention` | Năm đầu xuất hiện × năm quan sát | Nhà thầu quay lại |
| `mart_province_cluster` | Một tỉnh | Nhóm K-Means, tọa độ PCA và 8 chỉ số đầu vào |

Chi tiết khóa chính, khóa ngoại nằm ở `KEYS` và `FOREIGN` trong `src/procurement/gold/star_release.py`. Mỗi lần phát hành đều kiểm tra lại toàn bộ.

## Dữ liệu từ khi nào

Gold lấy từ 01/01/2022 đến 31/10/2026. Hệ thống đấu thầu mới chạy từ 17/09/2022, nên trước đó chỉ có kế hoạch với số lượng ít. Thông báo mời thầu, mở thầu và kết quả năm 2022 chỉ có từ tháng 9 đến tháng 12.

Vì vậy năm 2022 được hiển thị nhưng không làm gốc so sánh:

- Tăng trưởng theo tháng chỉ tính khi tháng gốc từ 10/2022. Tăng trưởng theo năm chỉ tính khi năm gốc từ 2023.
- K-Means và biểu đồ đặt cạnh vốn đầu tư công chỉ dùng năm trọn vẹn từ 2023.
- Bộ lọc năm ở tab Cạnh tranh ghi rõ "2022 · T9–T12".

Các mốc này nằm trong `src/procurement/gold/period_v4.py`.

## Vì sao thiết kế như vậy

- **Fact ở mức chi tiết nhất dashboard cần.** Nhờ đó đổi tỉnh, tháng hay lĩnh vực đều tính lại được từ fact. Riêng số nhà thầu không cộng dồn được giữa các tỉnh, nên fact nhà thầu giữ mã nhà thầu để đếm lại đúng ở từng cấp.
- **Mart dành cho phép tính lặp lại hoặc tốn thời gian**, và cho kết quả mô hình.
- **`mart_province_cluster` nằm trong Gold** vì dashboard đọc trực tiếp kết quả phân nhóm. Phần giải thích cách chọn K và chọn biến (elbow, silhouette, tương quan) là bằng chứng đánh giá mô hình, nên để ngoài Gold, ở Dashboard 29.
- **Ô trống ở lĩnh vực và hình thức được ghi là `UNKNOWN`** để mọi dòng fact đều nối được sang dim.

## Cập nhật hằng ngày

Job `sync_silver_gold` lúc 10h tính lại các bảng có đầu vào thay đổi trên nhánh Iceberg riêng, kiểm tra khóa, ghi bản phát hành vào PostgreSQL rồi mới chuyển sang bản chính. `data/r6/gold_tables.json` ghi 14 snapshot và dấu nhận dạng đầu vào.

- Đầu vào không đổi thì giữ nguyên bản phát hành.
- Bảng rỗng hoặc sai khóa thì dừng, dashboard vẫn dùng bản cũ.
- Nếu các nhóm K-Means đổi tới mức không còn khớp tên nhóm, hệ thống giữ kết quả nhóm cũ, in `KEPT_PREVIOUS` và vẫn cập nhật các bảng khác.
- Bị ngắt sau khi công bố thì lần chạy sau chuyển nốt phần còn lại.

Các bảng được chuyển lần lượt, nên trong vài giây chuyển bản dashboard có thể thấy bảng mới cạnh bảng cũ. Các thẻ nhận xét bằng chữ ở tab Phân nhóm địa phương là văn bản viết sẵn theo số 2023–2025, cần xem lại khi số liệu các năm đó thay đổi.

Dashboard chỉ cần phát hành lại khi sửa câu SQL trong `src/procurement/bi/star_sql.py`, bằng `infra/live/publish_star_dashboard.py`. `infra/r6/explorer.sh` là cách đóng gói cũ từ các bảng `v4_*` đã xóa, không dùng cho Dashboard 27.

## Quay lại bản cũ

- Bốn bảng `v4_*` và `gold.draft` đã xóa ngày 23/12/2026. Nội dung `v4_*` lưu thành CSV trong thư mục sao lưu bên dưới. Lệnh `compare`, `backup`, `activate` của CLI chỉ phục vụ các bảng này nên đã bỏ.
- `fact_bidder_activity` và `vw_bidder_cohort` cũng đã xóa. Bản mới của bảng này là `fact_bidder_monthly`.
- Ba fact sửa tại chỗ (`fact_award`, `fact_tender_notice`, `fact_economic_indicator`) có tag Iceberg `before_star_tables`.
- Ba dim trước đây là view. Định nghĩa còn trong `src/procurement/gold/star_views.sql`.
- Bản sao lưu Superset và metadata trước khi chuyển ở `artifacts/main_dashboard/before-star-tables/`.

## Kiểm chứng lúc chuyển

Chạy trên cùng bản Silver nên hai bên phải bằng nhau tuyệt đối. Script đối soát (`scripts/check_star_tables.py` trong thư mục sao lưu) cho kết quả:

- 14 bảng có khóa duy nhất, mọi khóa ngoại nối được sang dim.
- Bốn mart khớp từng ô với bảng `v4_*` tương ứng.
- 556.540 cặp nhà thầu–tháng, 350 dòng tab Nhà thầu và 1.656 cặp tỉnh–tháng tab Tiến độ khớp số cũ. 34/34 tỉnh cùng nhóm.
- 115/115 phép so từng biểu đồ của Dashboard 27 giữa bản cũ và bản mới khớp. Sau khi chuyển, 43 biểu đồ và 12 bộ lọc đều chạy.
