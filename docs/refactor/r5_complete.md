# R5 · Bản đánh giá Dashboard V4 mở rộng

18/12/2026 · [Bằng chứng](runtime/r5_complete.json) · [Gói Superset](../../artifacts/superset/procurement-v4.zip) · [Bốn CSV](../../artifacts/v4-data.zip) · [Bản sao Parquet](../../artifacts/v4-serving-backup.zip)

## Phạm vi

Bản này mở rộng [bản theo năm](r5_superset_v4.md) từ 24 lên 50 biểu đồ. Phạm vi quan sát 01/01/2023 đến 31/12/2025, quy về 34 tỉnh theo [quy tắc địa giới](r4_vn34_2020.md). GRDP hợp nhất dùng trọng số 2020, có ước tính. NSO 2025 có thể điều chỉnh. Kết quả thiếu TBMT vẫn vào tổng toàn quốc. Không chia đều giá trị chưa xác định địa điểm hoặc có nhiều tỉnh.

| Bảng phục vụ | Khóa trong cùng bản phát hành | Dòng | Cách đọc |
|---|---|---:|---|
| v4_country_year | Năm | 3 | Tổng quốc gia độc lập, nhà thầu distinct theo năm, CR10 và HHI tính lại từ từng bên nhận |
| v4_province_year | Năm × tỉnh | 102 | Chọn một năm để so sánh các tỉnh. Phần gán địa điểm từ TBMT đã nằm trong tổng |
| v4_country_month | Tháng | 36 | Kế hoạch và TBMT theo ngày công bố đầu tiên tương ứng, kết quả theo ngày công bố kết quả, hoạt động và cạnh tranh theo ngày mở, chênh lệch theo ngày so sánh |
| v4_bidder_cohort | Năm đầu quan sát × năm quan sát | 6 | Tỷ lệ hoạt động trong nhóm gốc. Nhà thầu vắng một năm có thể quay lại |

Không cộng số nhà thầu distinct qua tháng. Mốc đầu tiên chỉ phản ánh dữ liệu từ 2023. Nhà thầu quay lại liên tiếp hoạt động cả hai năm liền kề. Tái hoạt động yêu cầu có khoảng trống. CR10 bằng tỷ trọng lượt trúng của mười bên nhận nhiều nhất trong số lượt xác định được bên nhận. HHI bằng tổng bình phương thị phần lượt trúng nhân 10.000. Hai chỉ số đo theo lượt trên toàn quốc, không dùng để kết luận về cạnh tranh trong một thị trường ngành cụ thể. Giá trị kế hoạch chỉ bao gồm giá gói quan sát được.

## Làm mới và khôi phục

[Pipeline](../../src/procurement/gold/annual_v4.py) ghim snapshot theo nhóm. Thay đổi package_location làm mới kết quả và kế hoạch. Thay đổi opening_submission làm mới nhóm vòng và dashboard. Thay đổi award_lot làm mới ba nhóm ngoài kế hoạch. Đọc lại đầy đủ nhóm bị ảnh hưởng để phản ánh sửa và rút bản ghi. Đổi logic phải tăng phiên bản cache. Thư mục tạm có mã băm nhà thầu, cần giữ riêng. Bản bàn giao chỉ có dữ liệu tổng hợp.

[Bộ kiểm tra](../../src/procurement/gold/marts/serving_v4.py) đối chiếu tháng với năm, tổng tỉnh với phần gán được, kiểm tra nhóm nhà thầu và cùng kỳ chốt. Ghi phân vùng năm thay đổi lên nhánh rồi đọc lại trước khi kích hoạt cả bốn snapshot bằng một giao dịch PostgreSQL. Thay đổi release_id trên mọi dòng có thể làm mới mọi năm. Dùng namespace shadow mới cho cấu trúc bốn bảng. Không áp trực tiếp lên bản hai bảng.

Khi cần quay lại, chọn manifest cũ còn đủ snapshot bằng GoldReleaseStore.rollback với expected là bản hiện hành và dùng đúng dashboard cùng bản. Nếu mất kho tạm, xác minh SHA-256 của ZIP theo bằng chứng trước khi dùng [restore_frames](../../src/procurement/gold/control/v4_backup.py). Hàm kiểm checksum từng Parquet, nạp lại bốn DataFrame và kiểm tra nghiệp vụ. Chỉ phát hành vào namespace shadow mới cùng pin nguồn đã xác minh. ZIP không sao lưu lịch sử Iceberg, PostgreSQL, Silver hoặc cấu hình Superset.

## Chạy lại

Chuẩn bị Java 21, Spark, JAR Iceberg và các tệp NSO theo [R4](r4_vn34_2020.md). Đặt NSO_DATASETS_ZIP và NSO_ANCHOR_CSV. Sử dụng catalog đọc được snapshot R0 và Docker có các image trong script. Thư mục tạo mới dưới /tmp.

```bash
set -e
export PYTHONPATH=src:. SPARK_LOCAL_IP=127.0.0.1
export ANNUAL_INPUTS=$(mktemp -d /tmp/v4-review.XXXXXXXX)
for mode in plans awards dashboard rounds
do
  .venv/bin/python tests/validation/gold_annual_inputs.py "$mode" "$ANNUAL_INPUTS" --through 2025 --boundary VN_34
done
bash tests/validation/run_v4_shadow.sh > "$ANNUAL_INPUTS/run.log" 2>&1
output=$(awk '/^OUTPUT /{print $2}' "$ANNUAL_INPUTS/run.log")
.venv/bin/python tests/validation/gold_v4_review.py "$output" "$ANNUAL_INPUTS/data.zip"
```

Gói preview.zip dùng số liệu cố định qua Trino VALUES. Import dạng nháp vào Superset 4.1.2 riêng có kết nối Trino tương thích. Hai gói old.zip và new.zip tham chiếu snapshot của stack thử đã thu dọn nên không dùng sau phiên thử. Không ghi đè dashboard đang phục vụ.

## Nghiệm thu shadow

| Hạng mục | Kết quả | Bằng chứng và giới hạn |
|---|---|---|
| Nguồn và đối soát | PASS | 13 snapshot Silver đã ghim. 941.509 kế hoạch, 36 tháng. [Kiểm tra độc lập](../../tests/validation/gold_v4_review.py) khớp VND, số lượt trúng, bên nhận xác định được, CR10 và HHI cả ba năm |
| Iceberg và PostgreSQL | PASS | Nạp hai năm rồi thêm năm 2025 tại cùng kỳ chốt. So từng dòng với đầu vào tính đầy đủ. Chạy lại NO_OP. Trino thấy 68 → 102 → 68 → 102 dòng tỉnh |
| Sửa và rút trên bản sao | PASS | Giảm một kế hoạch có giá và điều chỉnh số tiền tháng 1/2025 trên bản tổng hợp thử. Chỉ bảng tháng đổi snapshot. Rút cả tháng bị chặn, bản đang phục vụ giữ nguyên. Rollback thành công |
| Phục hồi dữ liệu | PASS | Đọc bốn snapshot, tạo ZIP, kiểm checksum, nạp lại và so tất cả 147 dòng với đầu vào |
| Superset | PASS | 150 truy vấn API trên ba dashboard. Mỗi dashboard có sáu tab và 50 biểu đồ. Bộ lọc tỉnh năm 2024 trả đủ 34 địa phương |
| Sửa và rút từ lịch sử thực | BLOCKED | [So số dòng](../../tests/validation/gold_v4_snapshot_delta.sql) giữa ba snapshot award_lot chỉ thấy chênh lệch ngày 01/11/2026, ngoài phạm vi. Phép đếm không phát hiện thay đổi giữ nguyên số dòng. Cần cặp snapshot có thay đổi đã xác định trong kỳ để nghiệm thu toàn luồng |
| Chuyển production | BLOCKED | Chờ duyệt vận hành, lịch chạy, chính sách lưu snapshot, phục hồi metadata và kiểm tải đồng thời. Không tự chuyển route hoặc thay đổi bảng đang dùng |

Chưa công bố trạng thái đang nhận thầu M04, tiết kiệm đã xác minh S09 và GRDP/người theo giá hiện hành P08. Các biểu đồ chênh lệch chỉ sử dụng vòng có giá đối chiếu. Bộ lọc tháng và năm theo tháng chỉ áp dụng với dữ liệu tháng. Các lát cắt ngành, loại hình và khoảng ngày tùy chọn trong đặc tả chưa được nghiệm thu.

### Hồi quy

581 kiểm thử nhanh đạt, 72 bỏ chọn, 42 cảnh báo. Ba kiểm thử Spark về nhóm cache, CR10/HHI và lịch sử nhà thầu đạt. Hai kiểm thử Iceberg tạm G01 và S01 đạt trên dữ liệu dựng kiểm thử. G01 đối chiếu sửa giá, rút lô với tính lại. S01 bảo toàn dữ liệu cũ khi một phần của đợt làm mới rỗng. Ruff, Pyright trên các module thay đổi và git diff --check đạt.

```bash
.venv/bin/pytest -q --ignore=tests/unit/spark
.venv/bin/pytest -q tests/unit/spark/gold/test_annual_v4.py tests/unit/spark/gold/test_trends_v4.py
.venv/bin/pytest -q -m integration tests/unit/spark/r0/test_r0_iceberg_regressions.py -k 'g01_award_revision_and_removed_lot_match_rebuild or s01_empty_refresh_preserves_old_rows_in_mixed_batch'
```

Đặt R0_ICEBERG_JAR tới JAR Iceberg runtime 1.10.0 cho lần kiểm thử tích hợp. Không cộng kết quả dựng kiểm thử vào bằng chứng thay đổi thực tế của Silver.

### Kiểm tra trình duyệt · PASS

Chromium mở bản tĩnh trong Superset thử nghiệm. Lần đầu phát hiện ô chọn hiển thị năm nhưng truy vấn chưa lọc, dẫn đến giá trị tỉnh rỗng. Đã ghim năm mới nhất trong defaultDataMask, giới hạn phạm vi bộ lọc theo tab, tăng chiều cao biểu đồ tỉnh và ẩn nhãn chồng trên cột tháng. Đối chiếu lại bốn dataset và 50 truy vấn với bản đã thử API, giữ nguyên SQL và công thức.

Chạy lại cả sáu tab có 50/50 chỉ tiêu trả số. Sáu truy vấn tỉnh có bộ lọc năm 2025 và mỗi truy vấn trả 34 dòng. P95 thời gian phản hồi 50 yêu cầu biểu đồ trong một lượt mở trên máy thử là 2,63 giây. Chưa đo nhiều người dùng. Trường browser_metrics_ms_rows trong JSON ghi lần lượt tên chỉ tiêu, mili giây và số dòng. [Ảnh thị trường](../../artifacts/superset/v4-review/v4-screen0.png) · [Ảnh tỉnh](../../artifacts/superset/v4-review/v4-screen5.png).
