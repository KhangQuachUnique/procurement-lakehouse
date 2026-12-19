# Dữ liệu cần bổ sung cho báo cáo 34 tỉnh, thành phố

> Cập nhật ngày 18/12/2026. [Bản chín nguồn mốc 2020](r4_vn34_2020.md) đã đủ cho phân tích thử 2023–2025. Nội dung dưới đây mô tả bộ nguồn trước khi bổ sung.

Mục tiêu trước mắt là so sánh 2023–2025 trên cùng địa giới 34 tỉnh. Để chạy lại 2023–2024, chưa cần tìm số liệu 2025. Giữ các bảng gốc. Không cần tự ghép tỉnh hoặc sửa Excel trước khi nạp.

## Ưu tiên số liệu NSO đã tính theo địa giới mới

Tìm ba chuỗi theo **tỉnh × năm**. Có thể nằm chung một file. Cần xác nhận phạm vi lãnh thổ của số liệu lịch sử đã được quy đổi về địa giới sau sáp nhập. Việc đổi tên tỉnh trên tiêu đề không đủ để xác nhận điều này.

| Chỉ tiêu | Cần lấy | Có sẵn |
|---|---|---|
| P07 | Tốc độ tăng GRDP theo giá so sánh, % so với năm trước, hoặc chỉ số năm trước = 100 | V03.10 có chỉ số cho 63 tỉnh. [Cục Thống kê đã công bố tăng trưởng 34 tỉnh năm 2025](https://www.nso.gov.vn/du-lieu-va-so-lieu-thong-ke/2026/01/thong-cao-bao-chi-ve-ket-qua-tang-truong-tong-san-pham-tren-dia-ban-grdp-cua-34-tinh-thanh-pho-nam-2025/). Chưa xác minh bảng số đầy đủ cho các năm trước |
| P08 | GRDP bình quân đầu người theo giá hiện hành, triệu đồng/người | [V03.12](https://pxweb.nso.gov.vn/pxweb/vi/T%C3%A0i%20kho%E1%BA%A3n%20qu%E1%BB%91c%20gia/T%C3%A0i%20kho%E1%BA%A3n%20qu%E1%BB%91c%20gia/V03.12.px/) có số gốc 63 tỉnh, đơn vị triệu đồng. Cần ghi chú xác nhận cơ sở giá của đúng bản tải |
| P09 | Tỷ lệ thất nghiệp trong độ tuổi lao động, % cả năm | V02.63 có tỷ lệ cho 63 tỉnh. Cần cùng định nghĩa độ tuổi, kỳ điều tra và phạm vi dân số |

Nếu có đủ ba chuỗi này thì **không cần tải thêm các bảng thành phần**. Nếu thiếu chỉ tiêu nào, chỉ tìm nhóm đầu vào của chỉ tiêu đó.

## Khi chỉ có dữ liệu theo 63 tỉnh

| Mục đích | Đầu vào theo từng tỉnh cũ | Cách tính sau khi gộp |
|---|---|---|
| P07 | 1. GRDP giá so sánh, giá trị tuyệt đối, cùng năm gốc, ưu tiên giá 2010. Lấy 2022–2025 | 100 × (tổng GRDP thực năm t / tổng GRDP thực năm t−1 − 1). Phải có cả năm 2022 để tính 2023. Chỉ cộng các chuỗi có tính cộng được |
| P08 | 2. GRDP giá hiện hành, tỷ đồng. 3. [Dân số trung bình năm](https://pxweb.nso.gov.vn/pxweb/vi/D%C3%A2n%20s%E1%BB%91%20v%C3%A0%20lao%20%C4%91%E1%BB%99ng/D%C3%A2n%20s%E1%BB%91%20v%C3%A0%20lao%20%C4%91%E1%BB%99ng/V02.03-07.px/), tổng số, nghìn người. Lấy 2023–2025 | Tổng GRDP tỷ đồng / tổng dân số nghìn người = triệu đồng/người. Không cộng dân số tổng với các dòng nam, nữ, thành thị, nông thôn |
| P09 | 4. Số người thất nghiệp **trong độ tuổi lao động**. 5. Lực lượng lao động **trong độ tuổi lao động**. Lấy 2023–2025, cùng đơn vị, kỳ, phương pháp và bộ trọng số | 100 × tổng số người thất nghiệp / tổng lực lượng lao động. Không thay bằng lực lượng lao động từ 15 tuổi trở lên. Ưu tiên tỷ lệ NSO công bố nếu có điều chỉnh trọng số sau sáp nhập |

Không lấy trung bình cộng của phần trăm hay GRDP/người. Có thể thử bình quân gia quyền từ V03.12 và V02.63 với mẫu số tương ứng nếu xác minh đúng định nghĩa, nhưng kết quả có sai số làm tròn. Không đưa ước tính này vào KPI mặc định. Cần đủ tất cả tỉnh thành phần theo [bảng quy đổi](vn63_to_vn34.csv), cùng phiên bản số liệu và mẫu số dương. Không trộn số tổng 34 tỉnh với thành phần 63 tỉnh trong cùng phép cộng.

## Giữ lại những gì khi tải

- Ưu tiên Excel gốc. Giữ tên bảng, mã tỉnh dạng chuỗi có số 0 đầu, tên địa phương, đơn vị, năm gốc, ghi chú về địa giới, nguồn, ngày cập nhật và trạng thái sơ bộ hoặc ước tính. Nếu ghi chú chỉ có trên web, lưu link và ảnh chụp phần thông tin.
- Để mở rộng toàn bộ lịch sử NSO từ 2018, lấy thêm 2017 cho GRDP giá so sánh nếu phải tự tính mức tăng năm 2018. Số liệu đấu thầu năm 2022 chỉ phủ một phần năm.
- Không cần tải lại V03.16, V04.02, V04.08. Ba file này là dữ liệu quốc gia. Không cần tải lại dữ liệu đấu thầu.
