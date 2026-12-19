# Gold dạng sao trên shadow

Bản thử nghiệm `gold.shadow_star_v1` đọc snapshot Silver VNEPS và bản NSO của release `v4_ed770794eeb24010a48eed4537ec53a9`. Cửa sổ báo cáo từ 01/01/2023 đến 31/10/2026. NSO dừng ở năm 2025. Bốn bảng `gold.mart.v4_*` vẫn phục vụ Dashboard 21.

## Sơ đồ truy vấn

```mermaid
erDiagram
    dim_date ||--o{ fact_procurement_plan : plan_publication_date
    dim_date ||--o{ fact_tender_notice : first_publication_date
    dim_date o|--o{ fact_tender_notice : opening_date
    dim_date o|--o{ fact_tender_notice : comparison_date
    dim_date ||--o{ fact_award : award_publication_date
    dim_date ||--o{ fact_bidder_activity : activity_month
    dim_date ||--o{ fact_economic_indicator : year_start
    dim_geography ||--o{ fact_procurement_plan : reporting_geography_key
    dim_geography ||--o{ fact_tender_notice : reporting_geography_key
    dim_geography ||--o{ fact_award : reporting_geography_key
    dim_geography ||--o{ fact_economic_indicator : geography_key
    dim_sector ||--o{ fact_tender_notice : bid_field
    dim_sector ||--o{ fact_award : bid_field
    dim_procurement_method ||--o{ fact_tender_notice : bid_form
    dim_procurement_method ||--o{ fact_award : bid_form
```

| Fact Iceberg | Một dòng ứng với | Quy tắc tổng hợp |
|---|---|---|
| fact_procurement_plan | Một `plan_key` đã giải quyết phiên bản | Đếm kế hoạch. Tổng giá gói quan sát được có cờ độ phủ, không đại diện tổng ngân sách. |
| fact_tender_notice | Một `notice_business_key` tại ngày chốt | Đếm thông báo theo ngày đăng đầu tiên. Tính cạnh tranh khi mở thành công theo ngày mở. Tính tiết kiệm theo ngày so sánh bằng tổng chênh lệch chia tổng giá gốc. |
| fact_award | Một cặp `result_id, award_lot_id` được xác định trúng | Đếm lô, cộng giá trị VND hợp lệ theo ngày công bố kết quả. Giữ cả lô thiếu liên kết gói. |
| fact_bidder_activity | Một `bidder_key, activity_month` | Đếm nhà thầu riêng biệt trong kỳ. Cộng số lượt dự thầu, thắng, thua, chờ và chưa rõ. |
| fact_economic_indicator | Một `geography_key, observation_year, indicator_code` | So sánh cùng đơn vị và cấp địa lý. Giữ trạng thái công bố và phương pháp ước tính. Đơn vị GRDP bình quân đầu người còn UNKNOWN. |

Tổng hợp từng fact tới cùng kỳ và địa bàn trước khi nối. Không nối trực tiếp các fact theo mã gói. Hoạt động nhà thầu ở cấp toàn quốc. `vw_bidder_cohort` lấy năm đầu quan sát trong cửa sổ dữ liệu, bao gồm năm không quay lại. Số nhà thầu hợp lệ nằm trên thông báo, không cần dimension nhóm số lượng.

- `dim_geography` là bảng Iceberg. Áp dụng hồi tố 34 tỉnh và 6 vùng theo [Nghị quyết 252/2025/QH15](https://datafiles.chinhphu.vn/cpp/files/vbpq/2026/01/nq-252.pdf#page=7), đối chiếu [phân vùng của Bộ NN&MT](https://datafiles.chinhphu.vn/cpp/files/vbpq/2026/01/94-bnnmt.pdf#page=11). Cả nước dùng VN. Đa địa bàn và chưa xác định được tính vào tổng quốc gia, không phân bổ tùy ý.
- Ba view Trino gồm `dim_date`, `dim_sector` và `dim_procurement_method`. Khóa ngày kiểu DATE. Nối mã lĩnh vực và hình thức lựa chọn bằng `coalesce(nullif(trim(code), ''), 'UNKNOWN')`. Giữ nguyên mã chưa có nhãn xác minh.
- Tận dụng hàm biến đổi V4 trong bộ nhớ. Không ghi thêm Gold Core. Bảng Iceberg v2, Parquet Zstd, mục tiêu 128 MiB mỗi file, chưa chia partition vì bản thử nghiệm đọc toàn kỳ.

## Chạy lại và khôi phục

Chỉ dùng các lệnh tạo trên namespace trống hoặc chọn đúng tên còn thiếu sau khi gián đoạn. Script từ chối ghi đè bảng và kiểm tra release khi tiếp tục. View chạy bằng CREATE VIEW. Không chạy lại view đã có.

```sh
.venv/bin/python -m tests.validation.star_shadow fact_procurement_plan fact_award
SPARK_MASTER='local[2]' SPARK_DRIVER_MEMORY=4g .venv/bin/python -m tests.validation.star_shadow dim_geography fact_economic_indicator fact_tender_notice
.venv/bin/python -m tests.validation.star_shadow fact_bidder_activity
.venv/bin/python -m tests.validation.star_check --create-views dim_date dim_sector dim_procurement_method vw_bidder_cohort
.venv/bin/python -m tests.validation.star_check
.venv/bin/python -m pytest -q tests/unit/spark/gold/test_star.py
```

Khi có lỗi, dừng đọc shadow, giữ nguyên các bảng và snapshot. Phục vụ tiếp bằng release hiện tại. Muốn dựng lại toàn bộ cần namespace mới đồng bộ trong runner và SQL.

## Nghiệm thu

Kết quả ngày 19/12/2026. Số giây đo từ lúc bắt đầu xử lý từng bảng đến khi tạo xong, không tính khởi động Spark. Dung lượng chỉ tính file dữ liệu hiện hành qua Iceberg `$files`.

| Bảng | Dòng | Byte | Giây |
|---|---:|---:|---:|
| fact_procurement_plan | 1.310.020 | 133.416.768 | 56,0 |
| fact_award | 3.345.375 | 388.430.987 | 102,1 |
| fact_tender_notice | 635.566 | 53.104.699 | 234,2 |
| fact_bidder_activity | 556.540 | 17.713.441 | 179,2 |
| fact_economic_indicator | 324 | 20.221 | 3,1 |
| dim_geography | 37 | 7.346 | 3,4 |

Tổng 565,24 MiB. Thông báo có lịch sử từ 17/09/2022. Dùng cờ `dim_date.in_reporting_window` trên đúng ngày sự kiện để lấy 1.400 ngày báo cáo trong 1.765 ngày lịch. Đếm theo ngày đăng được 579.892 thông báo từ 2023. Không lọc bỏ lịch sử trước khi tính mở thầu và so sánh giá.

- **PASS** 4 kiểm thử đơn vị và Ruff. Các khóa chính duy nhất, đủ giá trị, các ngày sự kiện có dữ liệu và khóa địa lý đều nối được. 7 mã lĩnh vực và 23 mã hình thức trong hai view.
- **PASS** So sánh hai chiều với 4 snapshot qua Trino. Khớp 28 chỉ tiêu gốc theo 46 tháng, số lô và tiền trúng ở 136 tỉnh-năm, 9 chỉ tiêu NSO trong 2023–2025, 10 dòng cohort của 173.373 nhà thầu. Xem chính xác danh sách đối soát trong `tests/validation/star_check.py`.
- **Đã khắc phục** Trino vượt 768 MB khi kiểm tra khóa lô. Chia 8 nhóm bằng CRC32 rồi đếm khóa gốc riêng từng nhóm. Spark local[3] 3 GiB hết heap ở bước thông báo. Lần chạy thành công dùng local[2] 4 GiB và checkpoint đĩa theo bước. Các bảng khác chạy local[3].
- **Chưa nghiệm thu chuyển đổi** Cần đo độ trễ truy vấn Superset, kiểm thử cập nhật tăng dần, khôi phục và đối soát phần KPI dẫn xuất còn lại. Riêng số kết quả công bố và ngày công bố trong mart năm có thể gồm cả kết quả chưa xác định trúng. Không thể suy ra đầy đủ từ fact chỉ chứa lô trúng. Giữ mart hiện hành cho các chỉ tiêu này.
