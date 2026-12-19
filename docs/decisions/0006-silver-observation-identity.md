# ADR-006 — Grain quan sát trong Silver

## Status
Proposed

## Date
2026-12-17

## Context

Silver thay slice theo `source_date` từ Bronze commit. `revision_id` không chứa ngày, còn dedup chạy trong từng batch. Ingest lại cùng payload qua hai ngày có thể cho kết quả khác giữa backfill theo tháng và hai lần daily. Quan hệ child theo `revision_id` có thể fan-out khi kết hợp nhiều ngày. Ngày không có Bronze commit và ngày có commit rỗng là hai trạng thái đầu vào khác nhau.

## Decision

Đề xuất mỗi dòng Silver revision đại diện cho một revision được quan sát vào một ngày, khóa `(source_date, revision_id)`, với điều kiện fixture nguồn xác nhận một quan sát cho mỗi revision/ngày sau dedup. Dùng `entity_id` để gom vòng đời nghiệp vụ. Giữ `revision_id` làm fingerprint revision, tách khỏi business key ổn định. Child mang đầy đủ identity của parent observation và child identity. Kiểm tra `resource` trong scope của bảng governance.

Chọn current/as-of trong một đường dùng chung dựa trên source-defined version, event time và observed time theo từng resource. Khi rank hòa và nội dung xung đột, giữ provenance và ghi conflict để xử lý bằng policy được duyệt. Với committed-empty refresh, xác minh khả năng replace chính xác parent, child và governance; missing day vẫn đi luồng missing-data.

## Alternatives Considered

- Lưu revision unique toàn cục và thêm observation table riêng. Mô hình tách storage revision/observation rõ, cần thêm bảng, joins và invalidation để phục vụ replay. Xem lại nếu cùng revision lặp qua nhiều ngày với chi phí lưu lớn hoặc nguồn có nhiều quan sát trong ngày cần lưu riêng.
- Giữ trạng thái latest duy nhất theo entity. Dễ phục vụ current, mất dữ liệu quan sát cần để kiểm toán backfill.

## Consequences

Kiểm chứng daily và backfill cho kết quả bằng nhau trên cùng commit set, exact raw conservation, child FK và xóa đúng scope. Cần xác minh source version semantics cho cả sáu resource, đặc biệt notice family/reoffer, thứ tự mở thầu, lot và contractor. Thay grain cần shadow rebuild có đối soát. Quyết định chờ review R0.
