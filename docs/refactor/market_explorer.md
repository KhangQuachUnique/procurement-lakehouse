# Phân tích thị trường trên Superset · 23/12/2026

[Dashboard chính 27](http://127.0.0.1:8088/superset/dashboard/27/) có 6 tab, 43 biểu đồ và thẻ KPI, đọc trực tiếp [14 bảng Gold](gold_tables.md) qua 15 dataset. Các dashboard 16–26 và 28 đã xóa ngày 23/12/2026, bản sao lưu ở `artifacts/main_dashboard/before-dashboard-cleanup/`.

- **Phân nhóm địa phương** (trước đây là Chân dung đấu thầu địa phương) chia 34 tỉnh thành bốn nhóm bằng K-Means trên 8 chỉ tiêu, bình quân 2023–2025. Gồm 4 biểu đồ: PCA, GRDP/người theo nhóm, số gói trúng mỗi năm theo nhóm, và so sánh 6 chỉ số của một tỉnh với nhóm và cả nước (tỷ lệ so với trung bình cả nước, kèm bảng số thật). Bộ lọc **Tỉnh, thành (biểu đồ 4)** chỉ đổi biểu đồ cuối. K-Means tính trong `src/procurement/gold/marts/province_cluster.py`.
- **Thị trường** cho phép chọn kỳ trong 01/2023–10/2026, vùng và tỉnh. Chọn vùng để thu hẹp danh sách tỉnh. Bộ lọc này chỉ tác động đến tab Thị trường. Tổng toàn quốc gồm cả hồ sơ liên tỉnh và chưa xác định địa bàn. Top 10 chỉ xét hồ sơ gắn được với một tỉnh.
- **Tiết kiệm và đầu tư** có bộ lọc Địa phương riêng cho 4 thẻ và biểu đồ tháng. Giá đối chiếu và giá trúng tính trên cùng các vòng có cặp giá, theo tháng công bố kết quả. Chênh lệch chia cho tổng giá đối chiếu là tỷ lệ tiết kiệm. Toàn quốc gồm cả các vòng liên tỉnh và chưa phân bổ. Xếp hạng 5 tỉnh cao nhất và 5 thấp nhất theo kỳ được chọn. Biểu đồ đầu tư giữ năm 2023–2025 toàn quốc. Phạm vi giá trúng VNEPS và vốn đầu tư công NSO khác nhau nên không dùng để suy ra tỷ lệ giải ngân.
- **Cạnh tranh** dùng bộ lọc năm và địa bàn gói thầu riêng. Hai đường theo tháng so với cùng kỳ năm trước, từ năm 2024. Cơ cấu tính trên vòng thành công biết số nhà thầu theo ngày mở thầu. CR10 và HHI tính từ lượt trúng đã biết bên nhận theo năm công bố kết quả. Hạng 1–5 và 30–34 so sánh HHI trong 34 địa phương, chỉ đổi theo năm. Năm 2026 tính đến hết tháng 10.
- **Nhà thầu** có bộ lọc riêng theo địa bàn gói thầu, mặc định Toàn quốc. Chọn một trong 34 tỉnh để xem cả 7 biểu đồ và thẻ tại địa bàn đó. Địa bàn lấy từ gói thầu, không suy ra nơi đăng ký của doanh nghiệp. Toàn quốc tính lại trên tất cả lượt dự thầu, gồm cả liên tỉnh và chưa phân bổ. Một mã tham gia ở nhiều tỉnh chỉ được đếm một lần trên toàn quốc trong mỗi năm.
- Năm mở thầu giới hạn ba thẻ và hai biểu đồ cơ cấu. Hai biểu đồ lịch sử giữ trọn 01/2023–10/2026 của địa bàn đang chọn. Lần đầu xuất hiện, tham gia liên tiếp và tái hoạt động đều tính riêng theo địa bàn. Tỷ lệ thắng tính trên lượt dự đã xác định thắng hoặc thua.

## Cách đọc nhóm

Bốn chiều kinh tế, xã hội, quy mô đấu thầu, hiệu quả và cạnh tranh có trọng số như nhau, mỗi chiều 2 chỉ tiêu. Số nhà thầu/vòng không dùng làm đầu vào vì gần như trùng với tỷ lệ vòng một nhà thầu (tương quan −0,99). Bỏ nó không làm tỉnh nào đổi nhóm. K=4 cho 3, 6, 14 và 11 tỉnh, silhouette 0,283. Đây là điểm cao nhất trong các phương án từ 3 nhóm trở lên với mỗi nhóm ít nhất 3 tỉnh. Quảng Ninh, Nghệ An và Điện Biên nằm sát ranh giới nhất. Kết quả dùng để mô tả, không dùng để xếp hạng hay suy ra nguyên nhân.

[Dashboard 29](http://127.0.0.1:8088/superset/dashboard/29/) giải thích cách chọn K và chỉ số bằng elbow, silhouette và tương quan Spearman. Dashboard này là kết quả phân tích một lần nên giữ số tĩnh.

## Giữ bộ lọc khi tải lại Dashboard 27

Khi đổi tab hoặc tải lại, Superset 4.1.2 có thể gửi PUT chỉ gồm `json_metadata` từ phiên cũ. Nếu phiên đó còn sáu bộ lọc và hai bộ lọc tháng vẫn áp dụng cho Cạnh tranh, yêu cầu có thể làm mất Năm và Tỉnh, thành. Phiên cũ có tám bộ lọc và hai bộ lọc riêng cho Cạnh tranh cũng từng khôi phục bố cục 42 biểu đồ, làm mất ba radar và bộ lọc Năm phân tích. Trong `infra/superset/superset_config.py`, ứng dụng trả HTTP 409 cho cả phiên chín bộ lọc thiếu Địa phương của tab Tiết kiệm và hai dạng ghi tự động cũ này trên Dashboard 27. Các lần lưu có bố cục và các dashboard khác không thuộc phạm vi kiểm tra.

Sau khi cập nhật, kiểm tra bằng cách tải lại trang và chọn Hà Nội năm 2025. CR10 là 13,66% và HHI là 39,29. Xếp hạng vẫn có mười địa phương trong cả nước. Khi truy vấn thiếu bộ lọc, dữ liệu dự phòng là Toàn quốc và năm gần nhất. Khi chỉnh sửa tiếp, lấy bản Superset đang lưu để giữ các thay đổi bố cục của người dùng.

## Kiểm tra và phát hành

SQL của từng dataset ở `src/procurement/bi/star_sql.py`. Khi sửa SQL, chạy `infra/live/publish_star_dashboard.py` trong container Superset, xem trước rồi thêm `--apply`. Số liệu tự cập nhật theo job Gold hằng ngày nên không cần chuẩn bị lại dữ liệu bằng tay.

Bố cục, biểu đồ và dataset của Dashboard 27 và 29 xuất từ Superset vào `infra/superset/dashboards.zip`. Sau khi sửa trên giao diện, xuất lại bằng `superset export-dashboards` trong container và thay file này để repo khớp với bản đang dùng.

## Lịch sử bản 21 · 19/12/2026

**PASS về dữ liệu và phát hành** cho release `v4_ed770794eeb24010a48eed4537ec53a9`. Bốn mart ghim snapshot như bản 19. Không thay đổi Iceberg, lịch chạy hoặc công thức Gold. Không tạo view trong catalog Trino. Superset lưu SQL trong 12 virtual dataset.

| Tab | Cách đọc |
|---|---|
| Thị trường | Mặc định từ 01/2023 đến 10/2026. Chọn Đến hết tháng trước, rồi chọn Bắt đầu là toàn thời gian, lũy kế từ đầu năm hoặc một tháng cụ thể. Áp dụng cả cho cạnh tranh, tiết kiệm và tiến độ. Các biểu đồ tháng so với từng tháng năm trước. NSO hiển thị các năm đầy đủ riêng. |
| Nhà thầu | Tổng toàn lịch sử là 173.373 ID duy nhất, tính mỗi nhóm đúng một lần tại năm đầu quan sát. Bộ lọc năm điều khiển các chỉ tiêu năm riêng. Không cộng số ID từng tháng. Duy trì tính theo nhóm năm đầu quan sát từ 2023. Cột 2026 chỉ đến tháng 10. |
| Cạnh tranh | Vòng có 2 nhà thầu bằng tổng biết số lượng trừ nhóm 1 và nhóm từ 3. CR10 và HHI theo tháng, không lấy trung bình để suy ra năm. |
| Tiết kiệm | Tỷ lệ trên tổng giá đối chiếu và tổng giá trúng cùng mẫu. Trung vị chỉ có theo tháng. |
| Tiến độ | Lọc toàn tab theo địa phương, lĩnh vực và hình thức lựa chọn. Hai biểu đồ thời gian dùng chung các thông báo có đủ mốc đúng thứ tự, nhóm theo tháng đăng TBMT. Kế hoạch và kết quả có độ chính xác đến ngày. Hai khoảng giữa dùng số giây chia 86.400. Chỉ ghép kế hoạch theo mã định danh qua gói thầu khi không xung đột số kế hoạch. Tuổi tồn đo tại 31/10/2026 cho nhóm đã chọn, không tái dựng snapshot lịch sử. |
| Địa phương | Chọn năm NSO và hai trục. Ma trận giữ đủ 15 cặp. Nhóm Cao gồm các điểm bằng hoặc trên trung vị. Biểu đồ trễ so t với t+1 trên cùng mã VN34 trong hai năm gốc 2023 và 2024. Không suy luận nhân quả. |

### Bằng chứng

- 69 thành phần gồm 34 thẻ và 35 biểu đồ hoặc bảng. Đã kiểm tra nguồn, biểu thức và chạy truy vấn nhóm theo mặc định từ metadata Superset. Chưa xác nhận hiển thị và thao tác sau đăng nhập.
- Đối soát với 46 dòng tháng cho 1.081 khoảng tháng tùy chọn, 46 kỳ từ tháng đầu và 46 kỳ từ đầu năm. Kiểm tra số tháng, giá trị trúng, kế hoạch, thông báo, tỷ lệ chênh lệch, nhà thầu bình quân, điểm cuối của ba đường lũy kế và tăng trưởng giá trị. Đối chiếu ID toàn kỳ với tổng first_seen theo năm.
- Bản 20 đã kiểm tra 46 kỳ × 6 chỉ tiêu lũy kế và tăng trưởng khớp cột Gold. Năm đầu không gán tăng trưởng bằng 0. Đối chiếu Python và Trino cho 45 hệ số Pearson cùng 1.530 phân nhóm. Mặc định năm 2025, giá trị trúng và tăng trưởng GRDP có r bằng 0,06363 trên 34 tỉnh.
- Trên bản 20, 12 truy vấn thử theo grain của dataset mất 0,05–0,23 giây mỗi truy vấn khi chạy lại trên máy hiện tại. Đây là thời gian SQL riêng lẻ, chưa đo tải đồng thời hay render trình duyệt.
- 12 test BI đạt. Ruff và Pyright theo phạm vi đạt.

### Còn thiếu

Bốn mart chưa giữ đầy đủ loại gói × vùng × tháng hoặc cặp giá và số nhà thầu cùng vòng. Không ghép các tổng độc lập để tính tiết kiệm theo mức cạnh tranh. Chưa có dữ liệu thời lượng theo vùng trong bốn mart. Cần kiểm chứng liên kết chi tiết trước khi bổ sung các phân tích này. Chưa dùng dữ liệu mô phỏng của HTML.
