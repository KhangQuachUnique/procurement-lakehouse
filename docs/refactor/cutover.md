# Chuyển luồng mặc định · 19/12/2026

**PASS** cho chuyển dịch vụ, ingestion thật, Silver incremental, so sánh Gold và Superset. **Theo dõi** lần chạy tự động đầu tiên. [Bằng chứng](runtime/cutover.json) · [Mốc trước chuyển](r6_live.md).

## Đang phục vụ

- [Dashboard phân tích 21](http://127.0.0.1:8088/superset/dashboard/21/) dùng 12 dataset ảo trên cùng bốn snapshot. [Phạm vi, kiểm thử và cách phát hành](market_explorer.md).
- [Dashboard 19](http://127.0.0.1:8088/superset/dashboard/19/) dùng Superset, 6 tab, 51 biểu đồ và thẻ cho 50 chỉ tiêu. [Bản 18](http://127.0.0.1:8088/superset/dashboard/18/) vẫn dùng được để đối chiếu trên cùng bốn snapshot. Khi cần quay lại giao diện cũ, mở bản 18. Việc này không đổi release dữ liệu.
- [SeaweedFS Filer](http://127.0.0.1:8888/buckets/) chỉ mở trên loopback. Filer cho phép ghi, đổi tên và xóa. Chỉ dùng để xem dữ liệu. Vào `bronze/vneps/` hoặc `bronze/nso/`. File vật lý có thể thuộc commit cũ. Tra `bronze_meta.partitions.current_commit_id` trong PostgreSQL để xác định commit hiện hành.
- [Dagster](http://127.0.0.1:3000) chạy bằng systemd user, đã bật khởi động và xác minh Linger=yes. Máy cần bật, có mạng và Docker. Cả 6 daemon báo healthy. Spark local[3], Java 21, JAR cài sẵn.
- [Compose](../../compose.yaml) mặc định quản lý storage, metadata, trino-green, app-postgres và superset. app-postgres giữ tài khoản, metadata Superset. Đã gỡ object-storage cũ và giữ trino cũ ở trạng thái dừng. BI cũ dùng kết nối này có thể không truy vấn được.
- S3 tại 127.0.0.1:38333, bucket bronze, silver, gold. Catalog REST 38181. Trino 38085. PostgreSQL 35432, DB procurement_green, schema bronze_meta, silver_spark_meta và gold_spark_meta. Dùng .env cục bộ. Giữ các volume external có tiền tố procurement-r5-shadow vì chúng đang được sử dụng chính thức.
- Không khởi động hai stack dùng cùng volume. Không chạy lại prepare hoặc bootstrap khi vận hành hằng ngày. Không xóa data/r6, data/cutover, data/r5-final, volume hay snapshot.

## Lịch giờ Việt Nam

| Giờ | Job | Phạm vi |
|---|---|---|
| 08:00 | bronze_backfill_job | Tối đa ba ngày thiếu cũ nhất trong một tick. Khi bắt kịp, làm mới ba ngày đã đóng, trừ bid_opening được watcher xử lý. Tick thử lên kế hoạch 03–05/11. TBMT chạy trước mở thầu. |
| 09:00 | bid_opening_watcher_job | Đối chiếu seed rồi kiểm tra tối đa 31 ngày đến hạn mỗi lượt. Không bật sensor gọi liên tục cho 1.422 ngày đang chờ. |
| 10:00 | sync_silver_gold | Từ commit Bronze đến Silver và Gold, xuất bundle. Chặn thiếu ngày trong phạm vi, bảo toàn dữ liệu Silver khi đầu vào rỗng. |

Đã kiểm định cấu hình run request, trạng thái RUNNING và heartbeat. Các lịch độc lập với giới hạn đồng thời một run. Lịch 08:00 đã qua khi bật. Chưa quan sát trọn chu kỳ 08:00–10:00. Các lần cào mới không tự mở rộng cutoff 31/10/2026. Dashboard tiếp tục ghim pin đã duyệt. Khi KPI thay đổi cần đối chiếu bản tính lại trước khi phát hành bundle mới. Không dùng so sánh R5 làm điều kiện cho một kỳ khác.

## Kiểm chứng và giới hạn

- Cào project 05/11 thành công 13 trang, 633 bản ghi và 1 file 825.032 byte. SHA-256 khớp PostgreSQL sau chuyển. Chạy lại tái sử dụng cùng commit. Silver xử lý thêm đúng 633 dòng. Đã khớp 10.609 con trỏ với receipt, gồm 8.809 PUBLISHED và 1.800 SKIPPED_EMPTY. Tổng số file là 13.662.
- Gold khớp 196 dòng khi đối chiếu hai chiều, bỏ qua mã release. Khôi phục từ ZIP khớp bốn bảng. Ghi backup metadata mới tại data/cutover/live.dump. Hai attempt lịch sử còn trạng thái running trong metadata cũ nhưng không còn lease hiệu lực. Không chỉnh sửa lịch sử.
- Bản sao watcher 642.622 thông báo đã đổi namespace trên bản sao, seed lại 12 ngày thay đổi. 603.877 đã ghi nhận và 38.745 đang chờ. 2.439 bản ghi còn lỗi Invalid financial publication metadata. Không suy diễn đã có kết quả mở thầu. Giữ nguyên SQLite gốc.
- 612 test nhanh đạt, 73 bỏ chọn. Tách pytest khỏi .env vận hành, kiểm thêm đồ thị thật và kế hoạch lịch. Ruff, Pyright theo phạm vi và git diff --check đạt. Ổ còn khoảng 29 GB. Chưa thử mất máy hoặc khôi phục toàn bộ volume.

## Vận hành và quay lại

Từ gốc repo, chỉ chạy thủ công khi không có writer cạnh tranh.

```bash
docker compose ps
systemctl --user status procurement-dagster.service
infra/live/run.sh dagster schedule list -m procurement.orchestration.definitions
infra/live/run.sh watch status
infra/live/run.sh verify
infra/live/run.sh ingest --resource project --date 2026-11-05 --dry-run --json
infra/live/run.sh run
bash infra/r6/bi.sh verify
```

Khi cần tạm ngừng, dừng lịch và đợi run đang thực hiện kết thúc trước khi dừng service. Nếu lỗi ở việc chuyển volume, dùng `bash infra/live/switch.sh previous` sau khi đã dừng writer và kiểm backup. Lệnh chuyển các container giữ volume về dự án trước, không đảo các commit. Kiểm lại Trino, mạng và dashboard. Giữ writer cũ tắt cho đến khi đối soát mọi commit phát sinh, kể cả project 05/11. Không ghi đè metadata bằng bản dump cũ. Không chạy superset-init cũ để khôi phục dashboard.

## Kiểm tra sau cập nhật giao diện và Dagster ngày 19/12

- **PASS** [Asset graph](http://127.0.0.1:3000/asset-groups). GraphQL trả về 35 asset và 3 lịch RUNNING. Sáu nguồn VNEPS → 21 bảng Silver → manifest Silver → 4 mart → gói Superset. Hai node NSO mô tả đầu vào đã nhập riêng. Các bảng trong mỗi lớp chạy chung một bước Spark để giữ nhất quán. Asset gói Superset không tự công bố dashboard.
- **PASS** Run `7a692b66-9be5-445a-95cf-0daf4667814f` thành công trong 53 giây, 27 materialization, release giữ nguyên `v4_ed770794eeb24010a48eed4537ec53a9`. Đây là thời gian chạy lại khi không có commit mới. Job thủ công `verify_release` không gắn lịch, đã chạy thành công. Job có lịch vẫn có thể chạy tay.
- **PASS** Superset đã truy vấn 50 biểu thức trên bốn dataset ghim snapshot, kiểm tra 4 năm, 46 tháng, 10 nhóm nhà thầu theo năm và 34 tỉnh cho năm 2024. Thị trường mặc định 2026, tab địa phương mặc định 2025. Tháng chỉ lọc biểu đồ tháng. Chưa kiểm tra trực quan sau đăng nhập. Chưa có đủ dữ liệu liên kết để kết luận về tiết kiệm theo mức cạnh tranh.
- **PASS** Chromium duyệt ba bucket và trang thứ hai của `vneps/bid_opening_detail/`. 617 test ngoài thư mục Spark đạt, 73 test bỏ chọn. Chạy riêng regression Iceberg trên kho tạm, refresh rỗng trong batch hỗn hợp giữ nguyên dữ liệu Silver (1 test đạt, 33 giây). Ruff và Pyright theo phạm vi đạt.
- **BLOCKED** Chưa xác nhận watcher với nguồn thật sau sửa. 2.439 thông báo trên 39 ngày có cùng lỗi metadata mở tài chính. Lỗi được ghi chung theo ngày. Nếu API trả đúng trường round nhưng dữ liệu không hợp lệ, giữ pending và hẹn lại ngày sau, tiếp tục ngày khác. Lỗi API, xác thực, lưu trữ hoặc commit chưa chắc chắn vẫn dừng. Không xóa cờ lỗi cũ.

### Chạy bù

Chọn partition ngày trong `bronze_backfill_job` hoặc dùng CLI sau để xem trước. Ngày kết thúc tính cả ngày đã chọn.

```bash
infra/live/run.sh ingest --resource all --start-date 2022-01-01 --end-date 2026-11-06 --dry-run --json
```

Kiểm 1.771 ngày, còn 17 cặp nguồn và ngày thiếu commit trong khoảng này. Bỏ `--dry-run` mới thực sự cào. Mặc định tái sử dụng commit, tránh `--refresh` trên toàn bộ lịch sử. Sau khi hoàn tất Bronze, chạy `infra/live/run.sh run` để xử lý các commit thay đổi. Đây là đồng bộ tăng dần. Không có job live tự xóa và dựng lại toàn bộ kho. Gold bắt đầu từ 2023, giới hạn tại `gold/period_v4.py`. Cần duyệt phạm vi mới, kiểm tra độ phủ, đối chiếu và kiểm tra khôi phục trước khi phát hành kỳ mới.

### Luồng vận hành sau khi dọn

[CLI](../operations-and-guides/02-cli-reference-and-workflows.md) và [Dagster](../operations-and-guides/03-dagster-orchestration-manual.md) dùng chung job. Bỏ graph hai tầng cũ, các sensor watcher không còn đăng ký và UI riêng 8090. Kiểm tra commit đầu vào dùng chung `gold/control/coverage.py`. Giữ các công cụ replay tách biệt, bản sao lưu và volume hiện tại.

Đã kiểm tra lại sau thay đổi với 35 asset, ba lịch RUNNING, job verify thành công, dry-run sáu nguồn, ba bucket trên Filer và 69 thành phần dashboard 21. Các mốc triển khai trước đó được giữ ở trên để đối chiếu.


## Thu hồi kho cũ ngày 20/12/2026

Đã gỡ container đã dừng và volume `procurement-lakehouse_object-storage-data`. Giữ `procurement-r5-shadow_warehouse` và `procurement-r5-shadow_metadata` vì đây là hai volume đang phục vụ. `switch.sh previous` chỉ chuyển quyền quản lý hai volume đó. Không thể mở lại kho trước cutover bằng lệnh start.

Bản sao logic nằm tại `data/archive/20261220/` trên cùng ổ với hệ thống. Cần sao chép ra ổ riêng cùng các đường dẫn được liệt kê trong `verified.json` để phòng mất ổ. Không đưa dữ liệu hoặc thông tin kết nối vào Git.

1. Kiểm SHA-256 theo `verified.json` từ thư mục gốc. Đối chiếu 122.896 đường dẫn và kích thước trong `legacy_inventory.json`.
2. Trong kho cách ly, phục hồi 7.960 file từ các ZIP theo năm theo ánh xạ `bronze-existing.json`. Đọc 5.701 file từ `legacy-bronze-gap.zip` và các object còn lại từ sáu ZIP legacy khác. Kiểm từng checksum theo `legacy-bronze-verified.json` hoặc `sha256.json` trong ZIP. Giữ nguyên tên bucket và key, bỏ qua file chỉ mục.
3. Dùng `legacy-catalog.json` để đối chiếu lại 57 bảng và một view cùng vị trí metadata. Kiểm manifest Bronze với DB cũ trước khi nối Trino. Không ghi đè DB đang chạy. Đây là bản sao object và catalog. Chưa diễn tập dựng lại toàn bộ dịch vụ cũ.
4. Bảy ZIP shadow có chỉ mục riêng trong `archive.json`. Xem [phạm vi kiểm tra](gold_star_shadow.md). Giữ `data/r6/r5_baseline.json` cho lệnh compare.

**PASS** cho run `80ca9e17-c776-4b64-8768-a495fd27dabd` trên Spark Local, kiểm tra release sau khi gỡ volume, so sánh hai chiều 196 dòng, khôi phục bốn bảng tổng hợp từ ZIP và kiểm tra 69 biểu đồ của Dashboard 21. Gold mới `v4_647fce416fcf4906ba8ced508d2a2972` chưa chuyển sang BI. Superset vẫn đọc `v4_ed770794eeb24010a48eed4537ec53a9`.

**PASS** cho lượt chạy lại trên K3s sau khi hết DiskPressure. Run `ecbba1fd-016e-4e13-a32a-43227ba8261a` dùng Spark Standalone cùng máy cho Silver và Gold. Giữ nguyên release, đối chiếu đủ 196 dòng. Đã bật ưu tiên K3s, dự phòng local theo [hướng dẫn](../../infra/k3s/README.md). Chưa kiểm chứng full rebuild trên K3s. Không chạy backfill khi thiếu chỗ cho Spark ghi tạm.
