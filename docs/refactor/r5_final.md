# R5 Final · 19/12/2026

**PASS trên shadow một worker. Dừng trước R6.** [Bằng chứng, snapshot và checksum](runtime/r5_final.json) · [Mốc so sánh](r5_6_7_8.md)

## Nghiệm thu

| Hạng mục | Kết quả | Cách kiểm |
|---|---|---|
| Kho riêng | PASS | Compose `procurement-r5-shadow`, volume PostgreSQL và SeaweedFS riêng, ba bucket bronze, silver, gold. Sao chép 13.661 file theo manifest, 15.343.605.062 byte, kiểm SHA-256 trước khi đổi đường dẫn trong bản sao DB. Chạy lại khớp 13.661 ánh xạ. |
| Silver VNEPS | PASS | 21 snapshot R0, 33.255.004 dòng trước replay từ 01/01/2022 đến 31/10/2026. Đối chiếu count và tổng xxhash64 trên cột chung từng bảng. Bổ sung notify_id, is_internet, bid_form từ payload theo source_date và content_hash cho result_revision. |
| Replay | PASS | Spark K3s một worker cùng máy. 50 ngày bid_opening với 16.685 dòng, contractor_result ngày 31/10 với 965 dòng. 8.794 PUBLISHED và 1.796 SKIPPED_EMPTY có data_preserved trên 6 nguồn × 1.765 ngày. Chạy lại 0 nhập mới, 0 replay, giữ ID Silver. |
| NSO | PASS | 3.540 dòng trong silver.shadow_nso.nso_observation. Giữ mốc 2020 và VN_34. Chỉ tiêu kinh tế 2026 vẫn để trống. |
| Dagster | PASS | gold_v4_shadow_job chạy thủ công hai lần trong tiến trình, kiểm con trỏ nguồn trước khi công bố. Giữ nguyên release Gold. Không bật schedule. |
| Gold 01/2023–10/2026 | PASS | Spark local[2], 48 phân vùng shuffle. Tính lại từ cùng pin Silver với cache riêng, local[4], 32 phân vùng. Khớp từng hàng và mọi cột của 4 năm, 136 tỉnh-năm, 46 tháng và 10 cohort-năm. Kiểm thêm lũy kế, YoY và nhà thầu phân biệt từ Parquet bằng PyArrow. |
| Recovery | PASS | Backup 4 bảng, khôi phục vào gold.shadow_r5_recovery. Cùng fingerprint. Trino EXCEPT ALL hai chiều trả 0 dòng khác biệt cho từng bảng. |
| Kiểm thử | PASS | 605 test nhanh đạt, 73 bỏ chọn, 42 cảnh báo. Hai test Spark cache đạt. Ruff src tests, Pyright cho mã R5 mới và git diff --check đạt. |
| R6 | BLOCKED | Cần duyệt cách ghi nhận lịch sử, phạm vi chuyển luồng và thời điểm cutover. Không chạy đa worker theo thống nhất. |

Đường dẫn có dấu và khoảng trắng từng khiến Spark tạo cache ở thư mục mã hóa URL. Đã sửa đường dẫn local trong `gold/annual_v4.py`, kiểm đủ file trước khi đổi tên cache, thêm test với thư mục “Dự án”. Giữ bản ghi dở cũ ngoài workspace. Đã sao chép hai output hoàn tất về đúng chỗ, kiểm pin, sau đó xác minh bằng rebuild độc lập về cache. Lần chạy tiếp từ cache awards mất khoảng 8 phút 19 giây, lần tính từ cache riêng khoảng 7 phút 40 giây. Không dùng hai số này làm SLA vì cấu hình khác nhau.

## S02 và G07 cần chốt

- **S02** có 68 revision hợp đồng lặp trong phạm vi đã chốt, thêm 68 quan sát. Không trùng cặp ngày và revision, không khác content_hash hoặc khóa hợp đồng. Giữ hai lần quan sát trong Silver. Khi đếm revision ở Gold, khử trùng theo revision_id. Không tự chọn bản thắng nếu cùng khóa nghiệp vụ nhưng khác nội dung.
- **G07** đối chiếu 24 revision thuộc 12 số thông báo với Bronze. Không sai khác ở id, notifyNo, notifyId và bidId. Trong đó 11 thông báo có nhiều result_id. Có 9 nhóm thiếu ít nhất một notifyId. Chưa đủ cơ sở gộp theo số thông báo. Giữ RESULT_CONFLICT khi còn nhiều ứng viên.
- Khi mở cutoff từ cuối 2025 đến 31/10/2026, 4 lô 2024 trị giá 11.819.130.000 đồng và 18 lô 2025 trị giá 3.726.809.200 đồng thuộc các nhóm nhiều result_id. Riêng 618.425.000 đồng có cùng result_id, phiên bản 00, IS_PUBLISH và giá, ngày công bố 23/08/2025 và 30/09/2026. Với thứ tự hiện hành bản sau thắng. Tổng biến động 2025 khớp 4.345.234.200 đồng. Đề xuất hiển thị lịch sử theo cutoff trên dashboard, giữ nguyên release cũ để tái hiện báo cáo đã chốt.
- So ở **cùng cutoff 31/10/2026** với bản R5.6 trước replay, tổng trúng thầu từng năm không đổi. Nhà thầu hoạt động 10 tháng 2026 từ 45.837 còn 45.797. Không quy toàn bộ chênh lệch cho một ngày riêng lẻ.

## Vận hành và giới hạn

[Khởi tạo](../../tests/validation/r5_shadow.sh) · [Lệnh](../../tests/validation/r5_run.sh) · [Đối chiếu](../../tests/validation/r5_verify.py)

Chạy từ gốc repo. Bộ lệnh dành cho bản clone và snapshot R0 này. Giữ cả volume và data/r5-final, gồm khóa cục bộ, manifest, archive NSO và cache. Không đưa keys.env vào Git. Khi chỉ kiểm tra kho đã dựng, dùng lệnh trino.

```bash
bash tests/validation/r5_shadow.sh
bash tests/validation/r5_run.sh copy
bash tests/validation/r5_run.sh seed
R58_K3S_HOST="$LOCAL_SPARK_MASTER_IP" bash tests/validation/r5_run.sh refresh
bash tests/validation/r5_run.sh gold
bash tests/validation/r5_run.sh verify
bash tests/validation/r5_run.sh rebuild
bash tests/validation/r5_run.sh trino
```

Dữ liệu nhập từ Silver cũ được đánh dấu r5_seed trong receipt. Phép so hash kiểm tra di chuyển, không chứng minh nghiệp vụ mọi dòng Bronze. Chỉ 51 ngày được transform lại. Rebuild dùng cùng logic Gold, kiểm tra độc lập về cache và cấu hình. Không suy rộng thành parity toàn bộ lịch sử Bronze hoặc bảo đảm mọi trường hợp cập nhật. Các file không có trong manifest giữ nguyên ở kho cũ.

[Preview tĩnh](../../artifacts/r5-final/preview.zip) · [CSV](../../artifacts/r5-final/review.zip) · [Backup](../../artifacts/r5-final/backup.zip) · [Bundle trỏ shadow](../../artifacts/r5-final/shadow-v4.zip). Đã kiểm ZIP, chưa nhập Superset production.

Nếu lỗi, dừng job thủ công, giữ nguyên ref, snapshot và bundle. Dùng release đã kiểm ở shadow hoặc khôi phục backup vào namespace riêng rồi đối chiếu trước khi đổi con trỏ. Luồng production hiện hành vẫn chạy theo cấu hình cũ. Trước R6 cần lấy lại delta kể từ lúc clone, kiểm lại các đối tượng ngoài manifest, kiểm quyền truy cập, lịch chạy, bundle BI và phương án quay về routing cũ. Không xóa kho cũ.
