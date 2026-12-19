# R3.2 · Bảo vệ phạm vi Gold và đối soát trước publish

## Thay đổi

- Đường Gold incremental kiểm tra lineage Iceberg từ snapshot đã dùng tới snapshot đích. Append scan chỉ chạy khi từng bước đều là append và snapshot cũ nằm trong lineage. Delete-only, delete rồi append, overwrite, rewrite và thiếu ancestry chuyển về rebuild từ cùng input pin.
- Thay đổi ở result, award lot/contractor, package/notice location hoặc opening submission dùng fallback. Đây là các bảng mà planner cũ chưa theo dõi được đầy đủ quan hệ parent hoặc dòng bị rút. Snapshot thay đổi nhưng affected keys rỗng cũng kích hoạt rebuild. Khi event bounds hoặc ngày quan sát đổi, legacy runner không trả NO_OP chỉ vì refs giống nhau.
- Quality gate đối chiếu Award và Supplier theo ngày, địa bàn, lĩnh vực và currency, với số scopes, effective scopes, eligible amounts và giá trị. Tổng tiền trong báo cáo CLI là VND. Null measure hoặc mismatch chặn candidate. Tăng phiên bản logic manifest để lượt cũ qua kiểm tra mới một lần.

## Bằng chứng và nghiệm thu

| Ca | Kết quả |
|---|---|
| Append thật rồi delete-only, tiếp theo lại append | PASS. Append-only đọc đúng dòng thêm. Cả hai lượt có delete trong lineage đều bị từ chối để fallback. |
| Từng bảng award hoặc child thay đổi riêng, snapshot đổi nhưng không có affected keys | PASS. Rebuild nhận đúng bộ snapshot đã pin. |
| Cùng input, đổi start/end hoặc observation day | PASS. Đường legacy chạy rebuild thay vì NO_OP. |
| Award 100 VND + 30 USD, Supplier 90 VND + 40 USD | PASS. Gate chặn hai nhóm sai dù tổng gộp bằng nhau. Tổng VND báo riêng 100/90. |
| Iceberg integration | 14 PASS, 1 XFAIL cho lỗi reader legacy đọc trực tiếp main. Ca G01 đổi giá, bỏ lô, chuyển tháng và đối chiếu 27 bảng vẫn đạt. |
| Fast suite và Spark unit trọng tâm | 554 và 23 PASS. Ruff, Pyright trên module thay đổi và git diff check đạt. |
| End-to-end trên Docker | PASS. Gold qua fault injection và so 27 bảng với rebuild độc lập. Trino và Superset giữ đúng release/caches khi cùng tồn tại hai bundle. |

Golden regression chạy với JDK 21 và `R0_ICEBERG_JAR` trỏ Iceberg Spark runtime 1.10.0. [Iceberg regression](../../tests/unit/spark/r0/test_r0_iceberg_regressions.py) · [Spark units](../../tests/unit/spark/gold/test_phase5_incremental.py) · [Trino/Superset shadow](r3_1_gold_incremental_manifest.md)

## Khóa nghiệp vụ và phần còn mở

Trino chỉ đọc trên Silver snapshot đã pin, cửa sổ source date 01/05–31/10/2026. Có 425.721 result IDs, 624.980 cặp result ID/lot number, và không thấy ID kết quả có hơn một revision trong snapshot đó. Đếm thêm theo `(bid_id, notify_no)` cũng không thấy nhiều result IDs cùng nhóm trong cửa sổ này. Hai snapshot lịch sử được thử cho 425.721 kết quả giữ nguyên trong sáu tháng và 464 dòng thêm trong tháng 11–12, không có correction giữ cùng key trong cặp snapshot đó. Đây là bằng chứng thiếu cặp correction để kiểm stable lot/round identity. Không suy ra ID ổn định từ việc không quan sát được thay đổi. Query IDs: `20261217_121901_00076_2ea87`, `20261217_121904_00077_2ea87`, `20261217_121929_00078_2ea87`, `20261217_122001_00079_2ea87`, `20261217_122018_00080_2ea87`.

Scoped replacement còn **BLOCKED** với S02/G07 và bộ mẫu điều chỉnh/hủy nguồn có lịch sử đủ. Silver manifest nhiều bảng, retention/backup và full replay sáu tháng vẫn là điều kiện trước thay writer/reader đang phục vụ. Fallback được giữ cho tới khi path theo phạm vi chứng minh parity. Pilot R4.N quốc gia có thể thử độc lập mà vẫn giữ các gate này đối với KPI VNEPS và E02.
