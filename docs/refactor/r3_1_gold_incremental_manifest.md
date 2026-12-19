# R3.1 · Gold incremental và Superset theo release

## Phạm vi

`gold run --publish-manifest` dùng cùng đường manifest đã kiểm chứng ở Gold rebuild. Chế độ này nhận hai namespace shadow riêng, đọc active release trước khi pin input rồi so fingerprint. Fingerprint gồm 12 snapshot Silver, catalog/namespace, event bounds, observation day và phiên bản logic Gold. Chỉ trả `NO_OP` khi fingerprint khớp, đủ 27 output refs và các refs còn giữ. Release từ pilot trước thiếu fingerprint được refresh ở lượt kế. Khi thay input hoặc scope, runner dùng fallback full rebuild từ snapshot đã pin. Thay đổi nghiệp vụ, category taxonomy hoặc output contract cần bump `_GOLD_MODEL_VERSION` trong runner.

Manifest, receipt `PUBLISHED` và con trỏ active commit trong một transaction. CAS kiểm cả generation và run ID. Mất ACK xác minh bằng manifest đã lưu. Gold incremental chế độ này dùng active pointer thay vì chọn bản `PUBLISHED` mới nhất theo thời gian, nên rollback có hiệu lực cả với lần chạy tiếp theo.

`procurement-superset-bundle --pin-active-release` đọc đúng một Gold manifest từ `APP_DATABASE_URL`. Mọi quan hệ Iceberg trong SQL export pin `FOR VERSION AS OF`. Hai bundle có ID dataset/chart/dashboard và tên dataset riêng theo release. Điều này cho phép giữ bundle cũ đang được xem khi nhập bundle mới, cache và nguồn query tách theo asset. Superset runtime chỉ cần quyền đọc Trino và nhập bundle qua CLI/API chuẩn, không cần truy cập control DB để chạy chart.

## Nghiệm thu

| Tiêu chí | Kết quả |
|---|---|
| Không có thay đổi → NO_OP. Đổi observation day/phiên bản logic trên cùng input → có work | PASS trên Iceberg/PG thử nghiệm. Lượt giống hệt thoát trước bootstrap. Đổi as-of hoặc model version chạy vào đường rebuild. |
| Manifest incremental fallback so với rebuild độc lập | PASS. Cả 27 bảng khớp multiset trên fixture, trừ mã lượt publish. |
| Ngắt job sau bảng Mart đầu tiên, mất ACK, rollback và stale writer | PASS. Khi fail, Trino vẫn thấy 2,75 tỷ VND và watermark cũ. Sau commit, reader mới thấy 2,65 tỷ VND. Reader pin cũ và rollback vẫn thấy 2,75 tỷ VND. Stale writer bị từ chối. |
| Superset import hai bundle và truy vấn chart/cache | PASS trên Superset 4.1.2. Hai bundle cùng tồn tại với 34 datasets và 88 charts. Tất cả chart đã import trỏ đúng release. Chart giá trúng trả 2,75/2,65 tỷ VND từ Trino và khi chạy lại đọc hai cache keys riêng. |
| Fast, Spark unit, Ruff, Pyright và kiểm diff | PASS. 554 fast test, 16 Spark unit tập trung Gold. Ruff, Pyright và `git diff --check` đạt. |

## Còn mở

- Đo chi phí fallback trên toàn cửa sổ sáu tháng. Scoped replacement dùng dependency closure và key ổn định là bước tiếp theo. Lượt này chưa chuyển Silver sang một manifest nguồn duy nhất và chưa cài release-aware scheduling/retention.
- Shadow reader dùng một bundle bất biến cho một release. Việc tự động đổi route, bảo vệ prev refs khi maintenance, và vị trí cutover bundle cần bài thử riêng. Namespace đang phục vụ chưa đổi. NSO tiếp tục ở mức kiểm tra workbook.
- Dùng riêng namespace dành cho manifest mode. Legacy runner vẫn dùng main và watermark cũ. Không trộn hai chế độ writer trên cùng namespace trong pilot.
- Phiên bản dashboard dùng để thử pin là bundle tương thích hiện tại. Thiết kế 65 KPI V4 vẫn theo kế hoạch riêng đã duyệt phạm vi.

## Kiểm chứng lại

`tests/validation/gold_o01_shadow.py` chạy Spark/REST/S3/PostgreSQL/Trino tạm với các biến `O01_*` trong [hướng dẫn O01](r3_o01_release_shadow.md). Đặt `O01_BUNDLE_DIR` vào thư mục tạm để xuất hai ZIP. Import cả hai vào một Superset 4.1.2 dùng DB metadata tạm, có tài khoản `shadow` và connection Trino alias `trino`. Mount ZIP vào `/bundles` và chạy `tests/validation/superset_release_shadow.py` trong container Superset.
