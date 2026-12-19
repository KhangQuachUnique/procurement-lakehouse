# R4 · Gold Core kế hoạch và liên kết gói thầu

**Phạm vi** — [F01 và liên kết với F02](../../src/procurement/gold/core/plan.py), [M01/M02/M07](../../src/procurement/gold/marts/plan_market.py) ở dạng DataFrame Spark, chỉ đọc. Giữ nguyên runner V3, 27 bảng hiện hành và bundle phục vụ.

## Hợp đồng thử nghiệm

- Đọc ba snapshot Silver được chỉ định. Một plan_key theo entity_id từ UUID kế hoạch, một package_key theo entity_id từ UUID gói. Lọc public_date đến ngày chốt, lấy ngày công bố kế hoạch nhỏ nhất đã quan sát. Thuộc tính lấy từ bản công bố gần nhất, sau đó theo thời gian ingest. Đồng hạng hai tiêu chí thì đánh dấu xung đột và không tính vào KPI. Revision ID chỉ xác định dòng bằng chứng. Đây là góc nhìn theo ngày sự kiện trên snapshot, chưa tái dựng thông tin thực biết tại một ngày trong quá khứ.
- Chỉ ghép plan_id của gói với source_id duy nhất của kế hoạch. Nếu hai plan_no đều có và khác nhau, từ chối liên kết. Giữ gói chưa ghép cùng lý do trong package_plan_link. F02 hiện hành vẫn có fallback theo mã. Cần đối chiếu lịch sử trước khi chuyển consumer.
- Tổng hợp địa lý về một dòng mỗi revision gói trước khi cộng tiền. Chỉ gán một tỉnh cho kế hoạch khi số gói khớp bid_pack và mọi gói đều chứng minh cùng tỉnh. Nhiều tỉnh giữ GEO_MULTI_UNALLOCATED, thiếu bằng chứng giữ GEO_UNKNOWN.
- Tách tổng đầu tư khai báo khỏi tổng giá gói dương VND đã liên kết. Không đổi USD hoặc tiền không rõ đơn vị thành VND. Không có giá đủ điều kiện thì giữ NULL. Trường authoritative_plan_budget_vnd luôn NULL. M02 thử nghiệm mang nhãn **Tổng giá gói quan sát thuộc KHLCNT**. Kèm số kế hoạch có giá và số kế hoạch khớp số gói, đủ giá. Số gói khớp chưa chứng minh ngân sách.
- M01 từ đầu kỳ có dữ liệu, M07 theo năm công bố đầu tiên. Nếu coverage_start sau 01/01 năm chốt, M07 trả NULL. Caller phải xác minh khoảng dữ liệu liên tục. Không dùng thời điểm ingest làm ngày công bố.

## Bằng chứng trên snapshot R0

[Chương trình kiểm tra](../../tests/validation/gold_plan_v4.py) chạy Spark local[2], driver 2 GB. Bảng plan_revision, package_revision và package_location lần lượt dùng snapshot 3675229737812987655, 9197855423406081496 và 2254692868309985497.

| Đối soát từ 01/05 đến 31/10/2026 theo source_date | Kết quả |
|---|---:|
| Kế hoạch / khóa riêng | 262.910 / 262.910 |
| Gói / khóa riêng | 556.432 / 556.432 |
| Gói liên kết / giá VND đủ điều kiện | 556.432 / 556.432 |
| Kế hoạch có số gói khớp | 262.910 |
| Kế hoạch GEO_UNKNOWN | 179 |
| Tổng VND quan sát từ gói và từ kế hoạch | 2.542.776.913.336.621,751800 |

Trino đọc độc lập hai nguồn qua 20261217_130359_00081_2ea87 và 20261217_130400_00082_2ea87, xác nhận không trùng entity_id trong cửa sổ. Truy vấn 20261217_130624_00083_2ea87 ghép trực tiếp hai nguồn theo plan_id, đối chiếu plan_no và tổng hợp theo source_id. Số kế hoạch, số gói và tổng tiền khớp Spark. Không suy rộng tính duy nhất sang toàn bộ lịch sử.

Chạy lại với JDK 21 và PYSPARK_SUBMIT_ARGS chứa Iceberg Spark runtime 4.0 và AWS bundle 1.10.0.

```bash
PYTHONPATH=src .venv/bin/python tests/validation/gold_plan_v4.py
PYTHONPATH=src .venv/bin/python tests/validation/gold_plan_v4.py --full-history
.venv/bin/pytest -q tests/unit/spark/gold
```

**PASS đối soát cửa sổ.** [SQL Trino](../../tests/validation/gold_plan_r0_trino.sql) chỉ dùng cho lát cắt R0 đã kiểm điều kiện duy nhất và tiền tệ. Lượt Spark thứ hai đọc tất cả lịch sử ba snapshot, xếp hạng trước rồi lọc ngày công bố đầu tiên trong 01/05–31/10/2026. Vẫn thấy 262.910 kế hoạch, 262.910 có giá quan sát và số gói khớp, tổng VND bằng lượt đầu. Không trả M07 YTD với coverage_start tháng 5. Hai lượt khác nhau về cách chọn dữ liệu nhưng cùng kết quả trên mẫu này.

**Chưa phát hành.** S02/G07 vẫn cần chứng minh xử lý đổi UUID, thay đổi liên kết và xóa. Xác nhận chính sách bản sửa cùng ngày, điều kiện liên kết và nhãn M02 trước dashboard. Cần kiểm riêng continuity YTD, địa giới và coverage. Chưa thay đường đọc F02 hoặc đổi schema bảng vật lý. Rollback bằng cách ngừng dùng DataFrame thử nghiệm. Không có snapshot cần xóa.

**PASS kiểm thử.** 35/35 test Spark Gold trong 127,54 giây, gồm [ba test mới](../../tests/unit/spark/gold/test_plan_v4.py). Kiểm bản sửa, giá USD và giá 0, trùng location, nhiều tỉnh, thiếu khóa và coverage ngắn. Lỗi fixture Spark không được nhận khi chạy cả thư mục đã sửa trong test Gold và NSO. Chạy lại tích hợp NSO với ZIP thật đạt 3/3 trong 24,64 giây. Ruff toàn src/tests, Pyright các module mới và git diff --check đều đạt.
