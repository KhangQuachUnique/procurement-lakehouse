# R5.2 · Kiểm thử vận hành và quyết định trước R6

18/12/2026 · [Bằng chứng hai lượt chạy](runtime/r5_2_readiness.json) · [R5.1](r5_1_parity.md) · [Dashboard](r5_complete.md) · [Điều kiện nghiệm thu](MIGRATION_AND_ACCEPTANCE_PLAN.md)

**NO-GO cho việc thay flow production.** Bản V4 có thể tiếp tục dùng để review trên shadow. Mã nguồn hiện giới hạn ngày chốt V4 đến 31/12/2025. Nếu thay luồng hiện hành ngay, dữ liệu 2026 chưa có đường cập nhật V4 đã nghiệm thu. Chưa bật lịch, chuyển route, thay namespace, ghi hoặc xóa dữ liệu production.

## Phạm vi đã kiểm

| Hạng mục | Kết quả | Phạm vi |
|---|---|---|
| Dagster | PASS trong kiểm thử | Job theo lịch chặn trạng thái chưa hoàn tất và lỗi từng nguồn. Gold lỗi không báo ghi thành công. NO_OP phát observation cho 27 bảng |
| Sao lưu và phục hồi | PASS shadow | Hai lần dựng stack mới, phục hồi mỗi database vào tên mới, kiểm nội dung chín bảng và đọc lại qua ứng dụng |
| Đọc đồng thời | PASS shadow | 720 truy vấn Trino khớp dữ liệu kỳ vọng, 1/4/8 luồng, mỗi lượt 120 truy vấn ở mỗi mức |
| Superset | PASS shadow | Mỗi stack chạy 150 truy vấn API trước và 150 sau phục hồi, gồm hai dashboard ghim snapshot và một bản tĩnh |
| Luồng hằng ngày V4 | BLOCKED | Chưa có job cập nhật đầy đủ 2026, chưa có bằng chứng chọn cùng bộ snapshot Silver khi nhiều writer hoạt động |
| Khả năng phục hồi production | BLOCKED | Chưa diễn tập khi mất cả kho Iceberg hoặc máy chủ, chưa chốt RTO/RPO, quyền và chính sách giữ snapshot |

## Dagster và rủi ro chạy lệch ngày

[Definitions](../../src/procurement/orchestration/definitions.py) có 54 asset với 6 Bronze, 21 Silver, 10 Gold Core và 17 Gold Mart. Lịch theo giờ Việt Nam. Các giá trị STOPPED là mặc định trong code. Chưa xác minh trạng thái bật tắt trên daemon đang phục vụ.

| Giờ | Lịch hiện tại | Điều cần lưu ý |
|---|---|---|
| 08:00 | Bronze daily | Gửi yêu cầu làm mới ba ngày đã đóng gần nhất |
| 08:30 | Silver rồi Gold hai tầng | Không có điều kiện buộc cả ba yêu cầu Bronze kết thúc trước 08:30 |
| 09:00 | Seed bid opening | Lịch riêng. Không giả định kết quả vừa thu đã được đưa vào lượt 08:30 |
| 03:00 Chủ nhật | Maintenance | Chưa bật tự động cho V4. Cần bảo vệ refs phục hồi trước khi expire |

[Thay đổi trong repo](../../src/procurement/orchestration/spark_lakehouse.py) kiểm tra cả trạng thái tổng và trạng thái từng nguồn Silver. Trước đây, op theo lịch có thể trả thành công khi Gold trả FAILED. Đường E2E có thể phát materialization trước khi phát hiện lỗi. Nay job dừng khi trạng thái chưa hợp lệ. Multi-asset và E2E dùng chung metadata theo từng bảng. NO_OP vẫn báo thành công và ghi quan sát, tránh báo dữ liệu mới giả. Chính sách giữ dữ liệu cũ khi Silver refresh rỗng vẫn áp dụng. Trước khi triển khai, kiểm tra consumer nào phụ thuộc sự kiện materialization của NO_OP.

[Hồi quy](../../tests/orchestration/test_spark_lakehouse.py) dùng Dagster in-process với runner giả lập, kiểm FAILED, RUNNING, UNKNOWN, NO_OP, PUBLISHED, trạng thái Silver mâu thuẫn và quan hệ Silver → Gold. Tổng bộ nhanh đạt 586, bỏ chọn 73, có 42 cảnh báo. Ruff, Pyright trên các file Python thay đổi, bash -n và git diff --check đạt.

## Phục hồi metadata

[Script](../../tests/validation/run_v4_shadow.sh) chỉ chạy phần bổ sung khi đặt V4_READINESS=1. PostgreSQL 17 dùng pg_dump định dạng custom, truyền trực tiếp sang pg_restore một giao dịch trong database khác cùng container. So số dòng và MD5 của tập dòng JSON đã sắp xếp. Không lưu nội dung dump chứa cấu hình kết nối vào repo.

- Gold có 4 receipt, 3 manifest, 1 con trỏ active. Đọc con trỏ từ database phục hồi, dùng cả bốn ID snapshot trong Trino.
- Superset 4.1.2 có 3 dashboard, 150 chart, 12 dataset, 2 kết nối, 150 liên kết dashboard–chart và 150 metric. Chạy container Superset mới với database phục hồi, không import lại bundle.
- Thời gian dump và restore Gold là 143 và 322 ms. Superset là 225 và 203 ms. Số đo này loại trừ tạo database, khởi động dịch vụ, kiểm dữ liệu và chuyển route. Kho Iceberg gốc của stack tạm vẫn hoạt động. Sử dụng cùng khóa cấu hình Superset trong thử nghiệm. Phải bảo quản khóa thật qua hệ thống quản lý bí mật khi diễn tập thực tế.

## Hiệu năng Trino

[Workload](../../tests/validation/gold_v4_load.py) đọc sáu nhóm số liệu từ bốn bảng đã tổng hợp sẵn. Mỗi nhóm chạy 20 lần mỗi mức tải trên từng stack. Thời gian đo từ lúc gửi HTTP đến lúc nhận đủ các trang kết quả qua loopback. P95 lấy theo thứ hạng làm tròn lên. Trino 476 một node, heap 2 GiB và giới hạn query trên node 768 MB. Đã có truy vấn Superset trước khi đo. Không suy ra thời gian tải trang, backfill hay giới hạn người dùng từ phép đo này.

| Luồng đọc | P50 lần 1 / 2 (ms) | P95 lần 1 / 2 (ms) | 120 truy vấn lần 1 / 2 (giây) |
|---:|---:|---:|---:|
| 1 | 55,30 / 52,24 | 68,73 / 70,15 | 6,971 / 6,524 |
| 4 | 87,15 / 79,45 | 128,46 / 111,69 | 2,709 / 2,544 |
| 8 | 123,16 / 116,33 | 145,19 / 135,88 | 1,887 / 1,768 |

Cả 720 truy vấn đều ghi nhận 0 byte spill. Ở lượt hai, khởi động lại tiến trình Trino tạm ba lần, thời gian đến khi dịch vụ sẵn sàng lần lượt là 10,154 / 8,672 / 8,976 giây. Sau mỗi lần, chạy tuần tự sáu truy vấn đầu tiên, tổng thời gian 2,527 / 2,369 / 2,403 giây. Cả 18 kết quả khớp cùng release sau phục hồi. Chỉ JVM Trino khởi động lại, không xóa cache của hệ điều hành hay kho lưu trữ. Mỗi nhóm truy vấn được chạy theo cùng thứ tự nên có thể hưởng cache từ truy vấn trước.

Chưa có baseline cùng workload trên production để kết luận nhanh hơn bao nhiêu. Chưa đủ bằng chứng thay đổi partition, sort, file size hay chuyển view thành bảng. JSON lưu SQL, query ID, số liệu bộ nhớ, CPU, byte xử lý và spill theo từng truy vấn. Các ID chỉ phục vụ kiểm toán vì stack đã được thu dọn.

## Việc cần làm trước khi xin phê duyệt R6

1. Xác định kỳ phục vụ năm 2026. Mở rộng trên shadow với cutoff có coverage rõ ràng. Giữ NSO theo đúng năm có dữ liệu, không điền số 2025 vào 2026. Duyệt phạm vi KPI chưa đủ nguồn gồm M04, S09 và P08.
2. Chốt identity S02/G07 và manifest Silver nhất quán. Chạy sau khi xác nhận Bronze và Silver hoàn tất, chọn một bộ pin cho cả release. Khi thiếu dữ liệu bắt buộc, giữ release trước và cảnh báo. Thử hai snapshot thay đổi thật theo [R5.1](r5_1_parity.md) và đối chiếu cửa sổ sáu tháng, một năm theo kế hoạch.
3. Nối và thử job Dagster V4 riêng trên shadow. Kiểm lỗi trễ lịch, chạy chồng, mất ACK, stale cache và quyền truy cập. Đo backlog, freshness, chi phí writer và RTO/RPO với dữ liệu đủ kỳ. Giữ flow cũ đến khi duyệt.
4. Diễn tập khôi phục độc lập với backup metadata, khóa, file, catalog và refs còn đủ. Khi rollback phải khôi phục cùng manifest và đúng phiên bản dashboard. Chặn chuyển route nếu thiếu pin, phát hiện lệch dữ liệu hoặc không xác minh được bản khôi phục.
5. Trình chủ dữ liệu, BI và vận hành phê duyệt phạm vi, SLO, RTO/RPO, cửa sổ chuyển, thời gian giữ bản cũ và người có quyền rollback. Chưa có phê duyệt R6.

## Chạy lại

Chuẩn bị ANNUAL_INPUTS và các nguồn NSO như [R5](r5_complete.md#chạy-lại). Các bài kiểm thử dùng snapshot R5 và đầu ra tổng hợp đã tạo. Không cần khởi động lại Trino hiện hành.

```bash
.venv/bin/pytest -q --ignore=tests/unit/spark
V4_READINESS=1 bash tests/validation/run_v4_shadow.sh
```

Script in thư mục OUTPUT, file load.json và cold-1.json đến cold-3.json. Mỗi lần chạy tạo mạng Docker và các container tên riêng. Chỉ Trino thuộc mạng thử vừa tạo được khởi động lại. Các bản sao PostgreSQL thử được thu dọn cùng container khi kết thúc.
