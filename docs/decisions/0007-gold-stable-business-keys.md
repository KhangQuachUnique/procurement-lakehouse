# ADR-007 — Stable business keys cho Gold

## Status
Proposed

## Date
2026-12-17

## Context

`fact_award`, lot scope và opening key hiện phụ thuộc revision. Incremental Core upsert thiếu delete, nên một correction có thể giữ dòng trước và sau. Với lô biến mất, matching khóa mới cũng không giúp suy ra tháng cần dọn. Mô hình khóa nghiệp vụ cần giữ riêng nguồn xác nhận, revision và date roles.

## Decision

Đề xuất khóa Gold từ parent entity, vòng nghiệp vụ và scope đã đối chiếu nguồn. Candidate award identity gồm stable result/round và package hoặc source lot ID trong đúng namespace; candidate opening identity gồm notice/round identity sau khi kiểm thử reoffer/reround. Giữ revision và scope hiện tại làm lineage; cần chứng minh lot/source IDs ổn định giữa phiên bản trước khi dùng. Nếu khóa nguồn thiếu hoặc mơ hồ, đưa vào DQ theo policy được duyệt.

Khi refresh, thay toàn bộ tập dòng của affected parent, hoặc tính explicit deletes từ so sánh tập cũ/mới. Tính invalidation cả quan hệ và mốc ngày trước/sau; dùng cùng business transform cho rebuild và incremental. Fingerprint gồm input snapshots/commits, event bounds, observation day, namespace và version schema/rule/taxonomy.

## Alternatives Considered

- Dùng khóa hoạt động hiện tại với thêm cờ current. Dễ giữ history nhưng tăng rủi ro double-count ở dimension, bridge và BI nếu mọi consumer không dùng đúng filter.
- Chỉ đổi MERGE key. Xử lý được cập nhật cùng khóa, vẫn sót lô/member biến mất hoặc parent đổi quan hệ.

## Consequences

Migration phải kiểm thử R1→R2, xóa lô/member, cancel, child-only correction, chuyển tháng và replay. So sánh keyed multiset và KPI độc lập theo currency/scope với full rebuild. Nếu chưa bảo đảm closure, chọn rebuild rõ lý do. Các đề xuất này chưa đổi business rules ở baseline.
