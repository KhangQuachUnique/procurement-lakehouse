# R3 · G01 — Gold award sau correction

## Thay đổi

Gold dùng khóa `award_business_key` có mã revision. Với một kết quả có hai lô, bản sửa giữ một lô sẽ tạo khóa mới cho lô đó. `MERGE` theo khóa hiện tại giữ lại cả hai dòng cũ.

Khi snapshot của `result_revision`, `award_lot` hoặc `award_contractor` thay đổi, Gold chạy full rebuild từ chính bộ snapshot đã đọc ở đầu lượt. Rebuild thay dữ liệu toàn bộ Gold Core và Mart trong shadow, bao gồm savings, supplier và tháng award cũ. Quy tắc chọn phiên bản, grain, schema và logic KPI giữ theo baseline. Một bảng Silver chưa có snapshot tại thời điểm pin được đọc như bảng rỗng cho lượt đó.

Bước này dùng fallback cho mọi thay đổi ở ba input award, kể cả dữ liệu mới. Chi phí có thể là một full rebuild mỗi ngày có kết quả thầu mới. Cần đo trên dữ liệu thực và chốt phạm vi thay thế theo khóa cha trước khi triển khai production.

## Nghiệm thu

| Kiểm thử | Kết quả |
|---|---|
| R1 có hai lô, tổng 100 triệu. R2 sửa còn một lô 80 triệu và dời từ tháng 6 sang tháng 7. | PASS. Core còn đúng một award 80 triệu. Mart tháng 6 giữ dòng không liên quan. Cả 27 bảng khớp từng dòng với rebuild độc lập, trừ `release_id`. Chạy lại cùng snapshot trả `NO_OP`. |
| Từng bảng trong ba input award thay đổi riêng | PASS. Cả ba trường hợp dùng rebuild với bộ snapshot đã pin. Bộ unit incremental đạt 13 test. |
| Bảng Silver rỗng khi pin, có dữ liệu được append sau đó | PASS. Lượt đọc snapshot đã pin vẫn rỗng. |
| Fast suite và lint | PASS. 553 test đạt. Ruff, Pyright trên hai module thay đổi và `git diff --check` đạt. |
| O01 · Release nhất quán khi publish bị gián đoạn | BLOCKED cho cutover. Regression O01 đang XFAIL. |

Bộ integration có 12 test PASS và một XFAIL (O01). Lượt chạy dùng JDK 21 và `R0_ICEBERG_JAR` trỏ đến Iceberg Spark 4.0 runtime 1.10.0.

```bash
uv run --locked --no-sync pytest -m integration -rxX tests/unit/spark/r0
uv run --locked --no-sync pytest tests/unit/spark/gold/test_phase5_incremental.py
```

## Còn mở

- Chạy đối soát đầy đủ cửa sổ sáu tháng và đo thời gian rebuild với dữ liệu thật. Rebuild shadow ban đầu để dọn dữ liệu sót từ các lượt đã publish trước đây.
- O01 và các thay đổi quan hệ, dependency closure nằm ngoài ba input award trực tiếp vẫn thuộc R3. S02/G07 cần chốt identity và canonical selection trước khi triển khai scoped replacement.
- Lượt này chỉ ghi vào Hadoop Iceberg tạm để kiểm thử. Kết nối control store trong fixture được giả lập, chưa kiểm chứng rollback trên PostgreSQL và Trino.
