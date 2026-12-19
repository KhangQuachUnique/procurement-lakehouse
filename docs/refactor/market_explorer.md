# Phân tích thị trường trên Superset · 19/12/2026

[Dashboard 21](http://127.0.0.1:8088/superset/dashboard/21/) · [Bản 20](http://127.0.0.1:8088/superset/dashboard/20/) · [Bản đối chiếu 19](http://127.0.0.1:8088/superset/dashboard/19/)

**PASS về dữ liệu và phát hành** cho release `v4_ed770794eeb24010a48eed4537ec53a9`. Bốn mart ghim snapshot như bản 19. Không thay đổi Iceberg, lịch chạy hoặc công thức Gold. Không tạo view trong catalog Trino. Superset lưu SQL trong 12 virtual dataset.

| Tab | Cách đọc |
|---|---|
| Thị trường | Mặc định từ 01/2023 đến 10/2026. Chọn Đến hết tháng trước, rồi chọn Bắt đầu là toàn thời gian, lũy kế từ đầu năm hoặc một tháng cụ thể. Áp dụng cả cho cạnh tranh, tiết kiệm và tiến độ. Các biểu đồ tháng so với từng tháng năm trước. NSO hiển thị các năm đầy đủ riêng. |
| Nhà thầu | Tổng toàn lịch sử là 173.373 ID duy nhất, tính mỗi nhóm đúng một lần tại năm đầu quan sát. Bộ lọc năm điều khiển các chỉ tiêu năm riêng. Không cộng số ID từng tháng. Duy trì tính theo nhóm năm đầu quan sát từ 2023. Cột 2026 chỉ đến tháng 10. |
| Cạnh tranh | Vòng có 2 nhà thầu bằng tổng biết số lượng trừ nhóm 1 và nhóm từ 3. CR10 và HHI theo tháng, không lấy trung bình để suy ra năm. |
| Tiết kiệm | Tỷ lệ trên tổng giá đối chiếu và tổng giá trúng cùng mẫu. Trung vị chỉ có theo tháng. |
| Tiến độ | Phễu theo tháng đăng TBMT. Tuổi tồn đo tại 31/10/2026 cho nhóm đã chọn, không tái dựng snapshot lịch sử. |
| Địa phương | Chọn năm NSO và hai trục. Ma trận giữ đủ 15 cặp. Nhóm Cao gồm các điểm bằng hoặc trên trung vị. Biểu đồ trễ so t với t+1 trên cùng mã VN34 trong hai năm gốc 2023 và 2024. Không suy luận nhân quả. |

## Bằng chứng

- 69 thành phần gồm 34 thẻ và 35 biểu đồ hoặc bảng. Đã kiểm tra nguồn, biểu thức và chạy truy vấn nhóm theo mặc định từ metadata Superset. Chưa xác nhận hiển thị và thao tác sau đăng nhập.
- Đối soát với 46 dòng tháng cho 1.081 khoảng tháng tùy chọn, 46 kỳ từ tháng đầu và 46 kỳ từ đầu năm. Kiểm tra số tháng, giá trị trúng, kế hoạch, thông báo, tỷ lệ chênh lệch, nhà thầu bình quân, điểm cuối của ba đường lũy kế và tăng trưởng giá trị. Đối chiếu ID toàn kỳ với tổng first_seen theo năm.
- Bản 20 đã kiểm tra 46 kỳ × 6 chỉ tiêu lũy kế và tăng trưởng khớp cột Gold. Năm đầu không gán tăng trưởng bằng 0. Đối chiếu Python và Trino cho 45 hệ số Pearson cùng 1.530 phân nhóm. Mặc định năm 2025, giá trị trúng và tăng trưởng GRDP có r bằng 0,06363 trên 34 tỉnh.
- Trên bản 20, 12 truy vấn thử theo grain của dataset mất 0,05–0,23 giây mỗi truy vấn khi chạy lại trên máy hiện tại. Đây là thời gian SQL riêng lẻ, chưa đo tải đồng thời hay render trình duyệt.
- 12 test BI đạt. Ruff và Pyright theo phạm vi đạt.

## Vận hành

`bash infra/r6/explorer.sh verify` kiểm tra bản đã nhập. Với release mới đã duyệt và có đủ bằng chứng trong data/r6, chạy `bash infra/r6/explorer.sh draft`, kiểm tra rồi `bash infra/r6/explorer.sh publish`. Tách khỏi phát hành bản tham chiếu. Không ghi đè dashboard cùng slug. Cập nhật liên kết trên trình duyệt S3 khi đổi ID. Có thể dùng lại bản 20 ngay, không cần rollback snapshot.

## Còn thiếu

Bốn mart chưa giữ đầy đủ loại gói × vùng × tháng hoặc cặp giá và số nhà thầu cùng vòng. Không ghép các tổng độc lập để tính tiết kiệm theo mức cạnh tranh. Chưa có dữ liệu thời lượng theo vùng trong bốn mart. Cần kiểm chứng liên kết chi tiết trước khi bổ sung các phân tích này. Chưa dùng dữ liệu mô phỏng của HTML.
