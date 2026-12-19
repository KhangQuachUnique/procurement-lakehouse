# ADR-009 — Publication và recovery theo tập snapshot

## Status
Proposed

## Date
2026-12-17

## Context

Iceberg WAP cô lập candidate ở từng bảng. Fast-forward tuần tự để lộ release trộn khi lỗi ở bảng thứ hai. Gold rebuild publish Core trước Mart gate, và watermark thiếu output refs. Trino/Superset hiện đọc tên Mart theo main.

## Decision

Đề xuất manifest bất biến lưu input commit/snapshot IDs, output snapshot IDs, event/as-of bounds, contract/rule versions và kiểm tra quality theo release. Stage Silver hoặc Gold output trên candidate snapshots, tính Marts từ cùng Core candidate rồi audit tất cả. Publish bằng cập nhật con trỏ active release trong một transaction PostgreSQL có fencing theo namespace và compare-and-swap. Resolve kết quả commit chưa rõ trước retry. Chỉ nâng watermark sau khi có release đã publish, với trạng thái control nhất quán trong transaction.

Reader cần pin một release manifest cho cả truy vấn/phiên/bundle và có cache identity theo release. Thiết kế routing Trino cần proof-of-concept với snapshot đọc thực tế trước cutover. Rollback chuyển con trỏ về manifest trước khi refs đã được kiểm tra. Bảo vệ active, previous và các refs còn cần để replay; chọn thời hạn retention sau khi có SLA và chi phí.

## Alternatives Considered

- Giữ fast-forward tuần tự và thêm trạng thái điều phối. Có thể giúp retry writer và tiếp tục hữu ích cho main sync sau publish, consumer main vẫn có thể đọc trạng thái trộn.
- Dừng reader trong lúc chuyển main và bật lại sau verify. Phù hợp với cửa sổ bảo trì có downtime được đồng ý; độ cô lập phụ thuộc toàn bộ reader dùng khóa ngoài.

## Consequences

Cần fault injection trong stage, audit, publish và lost acknowledgement; thêm test concurrency, rollback, snapshot expiry và Trino consumer. R3 chỉ đóng O01 khi reader quan sát đúng một release dưới lỗi. Không tạo tag hoặc sửa settings retention trong R0. Quyết định chờ review.
