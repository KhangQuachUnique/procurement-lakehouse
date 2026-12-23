# Gold dạng sao trong gold.mart

> Tài liệu lịch sử. Thiết kế đang dùng từ 23/12/2026 ở [14 bảng Gold](gold_tables.md).

Bản thử nghiệm `gold.shadow_star_v1` đọc snapshot Silver VNEPS và bản NSO của release `v4_ed770794eeb24010a48eed4537ec53a9`. Cửa sổ báo cáo từ 01/01/2023 đến 31/10/2026. NSO dừng ở năm 2025. Bốn bảng `gold.mart.v4_*` vẫn phục vụ Dashboard 21.

## Dọn kho ngày 20/12/2026

Đã gỡ toàn bộ namespace thử nghiệm khỏi SeaweedFS sau khi lưu riêng 1.500 object (4,82 GiB). Còn lại Bronze `nso`, `vneps`, Silver `nso`, `vneps` và Gold `mart`. Tên Docker volume `procurement-r5-shadow_warehouse` và `procurement-r5-shadow_metadata` là tên lịch sử của **production đang hoạt động**. Không xóa volume theo chuỗi tên.

Đối chiếu `$all_entries` và `$all_manifests` của 32 bảng production trước khi gỡ. Không có tham chiếu đường dẫn shadow. Superset không dùng nguồn shadow. CLI `compare` đã khớp 196 dòng trước và sau khi gỡ, dùng mốc cố định `data/r6/r5_baseline.json` kèm kiểm tra SHA-256. Mốc này không đại diện các kỳ mới.

Các ZIP tại `data/archive/20261220/` chứa toàn bộ file gốc theo bucket và đường dẫn, cùng `archive.json` ghi checksum SHA-256 từng file và metadata catalog. Mỗi ZIP đã được đọc lại để kiểm tra. Chưa diễn tập khôi phục các ZIP này. Bản lưu cùng ổ không bảo vệ trước mất ổ. Khi cần phục hồi thí nghiệm, dùng môi trường riêng với cùng tên bucket, kiểm checksum, khôi phục đúng đường dẫn, đăng ký lại metadata theo `metadata-location` và kiểm tra pin trước khi chạy. Không khôi phục đè lên production.

Các bước bootstrap và chạy lại trên shadow bên dưới là lịch sử. Code location thử nghiệm cần dựng lại kho riêng trước khi chạy. Để kiểm tra bản hiện hành dùng `infra/live/run.sh verify` và `PYTHONPATH=src:. .venv/bin/python infra/live/verify_star.py`.

## Production từ 19/12/2026

**PASS** Job `sync_silver_gold` đã chuyển sang `gold.mart`. Dagster chạy Silver → 5 fact và dim_geography → 4 bảng tổng hợp → bundle. Trino phục vụ thêm dim_date, dim_sector, dim_procurement_method và vw_bidder_cohort qua view. Các phần về shadow dưới đây lưu bằng chứng trước chuyển đổi.

- Đã chạy thực tế `0085a74a-0c84-40f4-beeb-c72a9e9957bd` trong 82 giây trên Spark local[2], driver 4 GiB. Cấu hình máy và mẫu môi trường dùng cùng thông số. Sáu bảng dữ liệu mới chiếm khoảng 572 MiB. Không xóa bảng hoặc snapshot cũ.
- Kiểm tra đủ 196 dòng tổng hợp và mọi cột nghiệp vụ trước khi bật luồng. Đầu vào không đổi nên giữ nguyên release và 4 snapshot [Dashboard 21](http://127.0.0.1:8088/superset/dashboard/21/). Trình duyệt mở 6 tab, 77 phản hồi truy vấn thành công, không có cảnh báo lỗi. Không import bản dashboard trùng.
- Sau khi khởi động lại Dagster, API xác nhận 3 lịch RUNNING lúc 08h, 09h và 10h. Đã mô phỏng tick không gửi job. Lệnh `infra/live/run.sh verify` đạt. Chạy lại 33 kiểm thử BI, Dagster, Star và 5 kiểm thử Spark.
- `data/r6/star_live.json` lưu snapshot đầu vào của 4 bảng tổng hợp và dấu nhận dạng nguồn. Chỉ tính lại bảng bị ảnh hưởng trên branch riêng, từ chối bảng rỗng. Sau nghiệm thu, chuyển main bằng fast-forward. Nếu còn khóa `previous`, chạy lại job để hoàn thành phần bị ngắt. Khi main khác cả snapshot trước và sau, dừng để đối soát. Chuyển main từng bảng không nguyên tử giữa các bảng. Truy vấn liên bảng cần dùng đúng tập pin. Dashboard tiếp tục đọc snapshot đã công bố, không tự chuyển theo main.
- Khởi tạo một lần bằng `infra/live/bootstrap_star.py` từ bản shadow đã duyệt, sau đó `python -m tests.validation.star_check --mart --create-views dim_date dim_sector dim_procurement_method vw_bidder_cohort`, `python -m tests.validation.star_check --mart` và `infra/live/verify_star.py`. Dùng Python của venv với PYTHONPATH=src:. tại gốc repo. Bài kiểm tra chuyển lần đầu đối chiếu release gốc của bản sao. Sau cập nhật dùng `infra/live/verify_star.py` để đối chiếu các pin hiện hành.
- Nếu cần quay lại luồng cũ, tạm dừng lịch layered_daily, đợi hết run, triển khai lại bản `1e20bb5` từ checkout riêng với cùng cấu hình kho, nạp lại Dagster và kiểm tra release trước khi bật lịch. Giữ nguyên các snapshot, manifest và URL đang phục vụ. Xem [quy trình khôi phục](cutover.md) nếu đã phát hành dashboard khác.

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

## Tích hợp Dagster và Superset

Job thủ công `verify_star_dashboard` trong code location riêng `procurement.orchestration.star` đọc `gold.json` của bản ứng viên và xác minh release cùng snapshot với con trỏ Gold trong PostgreSQL. Lịch `sync_silver_gold` và Dashboard 21 giữ nguyên. Chạy trong môi trường Dagster đã cấu hình Spark của dự án. Lần đầu cần 6 bảng vật lý của bản chuẩn nêu trên. Không tạo bảng cho từng biểu đồ.

1. Xác minh manifest Silver và xác định các fact bị ảnh hưởng theo snapshot nguồn, mốc dữ liệu và mã release NSO. Nếu thay đổi quy tắc biến đổi, tăng phiên bản tương ứng trong `dependencies` hoặc `stage_key`.
2. Tái sử dụng snapshot còn phù hợp. Tính toàn bộ fact bị ảnh hưởng để cập nhật cả sửa đổi và xóa muộn. Ghi lên branch Iceberg mới và chặn refresh rỗng. Không đổi nhánh main. Bốn view của V1 mô tả bản chuẩn trên main. Bản mới phải đọc theo pin trong manifest, tránh truy vấn main rồi ghép với branch.
3. Tính lại các tổng hợp từ fact. Hai chỉ tiêu `results` và `publication_days` lấy từ toàn bộ quần thể kết quả, bao gồm kết quả chưa trúng. Tận dụng cache khớp snapshot hoặc dựng từ Silver nếu cache thiếu. Dùng lại hàm NSO để giữ metadata năm gốc và số tỉnh tiền thân sau khi xác minh từng quan sát với fact kinh tế.
4. Kiểm tra đủ khóa, mọi cột nghiệp vụ và trạng thái null trên 4 bảng so với snapshot ứng viên. Bỏ qua ID kỹ thuật `release_id` của hai lần build. So khớp chính xác tiền decimal, cho phép sai số tương đối hoặc tuyệt đối 1e-12 với float.
5. Công bố riêng trong `gold.shadow_star_bi` bằng cơ chế ghi các năm thay đổi và chuyển con trỏ sau khi kiểm tra. Gói Superset ở `data/r6/bundles/shadow-history-<release>.zip`. Ghi nguyên tử manifest `data/r6/shadow_star_bi.json` sau khi đóng gói. Lỗi giữa bước công bố và đóng gói có thể chạy lại job để phục hồi. Chưa import hoặc publish lên Superset đang chạy.

### Bằng chứng kiểm thử 19/12/2026

- **PASS** 32 bài kiểm thử BI, Dagster và contract, thêm 5 bài Spark về cache incremental và kết quả thầu. Ruff đạt.
- **PASS** 4 dòng quốc gia theo năm, 136 tỉnh-năm, 46 tháng, 10 nhóm năm. Khớp 196 dòng. Job Dagster cuối chạy 58,83 giây. Chạy lặp cùng đầu vào giữ nguyên release `v4_4d6cd7994c74404baad05301412c46b7` và cả bốn snapshot.
- **PASS** `.venv/bin/python -m tests.validation.star_dashboard` chạy SQL của 69 biểu đồ qua Trino với 12 dataset và 6 bộ lọc mặc định. Phép thử này không kiểm tra trình duyệt.
- **PASS** `.venv/bin/python -m tests.validation.star_recovery` dùng namespace riêng `shadow_star_recovery`. Nạp tập con đến 2025 của bản hiện tại, thêm kỳ 2026, gây lỗi trước khi chuyển con trỏ, xác minh bản cũ, chạy lại và so với toàn bộ bản đầy đủ. Đã rollback rồi khôi phục bản mới. Đây là phép thử cập nhật partition, không phải tái dựng lịch sử tại thời điểm cuối 2025. Chạy lại cần namespace thử trống, giữ nguyên bằng chứng cũ.
- **PASS** Ép thay đổi dấu nhận dạng đầu vào NSO trong bản sao tạm của manifest. Chỉ `fact_economic_indicator` tạo snapshot mới `7932063370339592265` trên branch thử. Khớp 324 dòng và cả 6 snapshot main giữ nguyên. Chưa có release VNEPS mới để đo tải khi nhiều fact thay đổi đồng thời.
