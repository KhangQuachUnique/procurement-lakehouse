# R5 · Dashboard V4 theo năm trên shadow

Ngày 18/12/2026. [Kết quả kiểm thử](runtime/r5_superset.json) · [Quy tắc địa điểm](r5_e02_shadow.md) · [ZIP tĩnh](../../artifacts/superset/procurement-v4-annual.zip) · [CSV toàn quốc](../../artifacts/v4_country_year.csv).

Báo cáo này lưu kết quả phiên bản 24 biểu đồ. Xem [bản 50 biểu đồ](r5_complete.md) để chạy lại với mã nguồn hiện tại.

## Phạm vi nghiệm thu

**PASS shadow** cho 2023–2025 với hai bảng Iceberg, mỗi bảng ghim một snapshot trong cùng manifest. V4 có 24 biểu đồ. Không thay bundle V3 trong Superset hiện hành. Năm 2025 có số NSO sơ bộ hoặc ước tính. Đơn vị tiền hiển thị là nghìn tỷ đồng.

| Tab | Chỉ tiêu và thời điểm |
|---|---|
| Thị trường | Giá trị trúng, số lô có giá, tiền được gán tỉnh từ TBMT theo ngày công bố kết quả và đầu tư công NSO theo năm. Phần gán từ TBMT đã nằm trong tổng |
| Nhà thầu | Nhà thầu distinct theo năm mở thực tế, số lượt, tỷ lệ thắng trên lượt biết thắng hoặc thua, số lượt chờ. Đếm sau gộp lô và giai đoạn |
| Cạnh tranh | Bình quân nhà thầu, tỷ lệ một nhà thầu, số vòng có số đếm và độ phủ trong nhóm vòng thành công |
| Chênh lệch giá | Hai tổng giá trên cùng mẫu, tỷ lệ chênh lệch và số vòng so sánh. Không diễn giải thành tiết kiệm ngân sách |
| Vòng đời TBMT | Nhóm theo năm công bố đầu tiên. Đếm thông báo, số đã mở, số mở đủ kết quả và ngày trung bình trên mẫu xác định được thời gian |
| Tỉnh và kinh tế | Bộ lọc một năm cho 34 tỉnh. Giá trị trúng, tăng GRDP, thất nghiệp và tỷ lệ một nhà thầu. GRDP 23 tỉnh hợp nhất dùng mốc 2020. P08 chưa công bố |

## Cách hoạt động

[run_v4_shadow](../../src/procurement/gold/annual_v4.py) nhận Spark, engine PostgreSQL, bộ ID snapshot Silver đã rà soát, thư mục cache riêng theo môi trường, NSO archive và release, ngày cuối năm, namespace shadow và đường dẫn ZIP mới. Phạm vi từ 2023 đến hết năm chọn, tối đa 2025. Khóa cache tính theo catalog, logic, kỳ và snapshot của từng nhóm. Thay đổi opening_submission làm mới hai nhóm dùng vòng thầu. Thay đổi package_location làm mới nhóm kết quả. Thay đổi notice_location làm mới cả ba. Đổi normalization hoặc mapping phải tăng phiên bản khóa cache.

Nhóm thay đổi đọc lại trọn lịch sử liên quan từ snapshot đã ghim. Không giả định append-only. Đầu ra tạm được cài theo thư mục sau khi ghi đủ. [Serving](../../src/procurement/gold/marts/serving_v4.py) kiểm đủ khóa, cùng release, trạng thái lượt tham gia, thời gian, tiền và tỉnh. So toàn bộ dòng của bảng nhỏ rồi ghi các phân vùng năm khác biệt vào nhánh riêng từ snapshot đang phục vụ. Thay đổi nhãn release trên mọi dòng có thể làm mới mọi năm. Chặn rút ngắn kỳ, refresh trống và trộn release. Công bố hai pin cùng transaction qua GoldReleaseStore. Khi rollback chọn lại manifest trước và bundle tương ứng. Không trỏ Superset vào main.

## Kiểm thử

- PASS 581 test nhanh, 72 deselected, 42 cảnh báo. Kiểm Spark bằng fixture cho cache, thay đổi snapshot và so với tính mới đạt. Ruff, Pyright các module thay đổi và git diff --check đạt.
- PASS dữ liệu thật cho 3 năm. Từ cùng kỳ chốt 31/12/2025, thử nạp hai năm rồi bổ sung năm 2025, so với toàn bộ dòng đầu vào, chạy lại NO_OP, rollback và khôi phục bằng PostgreSQL. Trino thấy 68 → 102 → 68 → 102 dòng. Hai bản dùng cùng kỳ chốt, không đại diện hai thời điểm thu thập lịch sử khác nhau.
- PASS Superset 4.1.2 tạm, 3 dashboard riêng, 72 truy vấn metric qua API, mỗi truy vấn cấp tỉnh lọc 2024 trả 34 dòng. Hai bản pin Iceberg và một bản tĩnh dùng Trino VALUES trên số liệu tổng hợp. ZIP bàn giao là bản tĩnh, yêu cầu kết nối Trino, không tự cập nhật. Hai ZIP pin trong môi trường thử đã hết hiệu lực khi thu dọn stack.
- Chạy lại theo môi trường [R4](r4_vn34_2020.md), tạo thư mục ANNUAL_INPUTS mới rồi chạy lần lượt các mode awards, rounds, dashboard với --through 2025 --boundary VN_34. Chạy bash tests/validation/run_v4_shadow.sh với cùng biến môi trường. Script tạo và thu dọn riêng stack thử nghiệm. Thư mục OUTPUT giữ ZIP và JSON.

**BLOCKED cho cutover**. Chưa kiểm được thay đổi hoặc xóa trên hai bộ snapshot Silver thực tế qua toàn bộ đường chạy cache mới. Dữ liệu thật đã kiểm theo từng bước với bộ pin R0. Chưa kiểm trình duyệt, tự chuyển dashboard, lịch chạy, backup và retention. Phần KPI tháng, cohort, tập trung nhà thầu và các bộ lọc chi tiết trong đặc tả V4 vẫn còn mở. Chưa đổi môi trường đang phục vụ.
