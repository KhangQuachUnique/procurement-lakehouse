# ADR-008 — TableSpec và migration Iceberg

## Status
Proposed

## Date
2026-12-17

## Context

Silver DDL strings, Core legacy SQL JSON và Mart column roles phân tán. Gold infer partition từ prefix, runner chứa thêm merge keys/date lists và Dagster chứa lineage riêng. `CREATE TABLE IF NOT EXISTS` chỉ bootstrap; bảng đang tồn tại có thể lệch field IDs, schema hoặc spec.

## Decision

Đề xuất TableSpec nhỏ dùng chung trên shadow, ghi name, columns/type/nullability, grain, keys, parent refs, date roles, dependencies, partition transforms, Iceberg properties, write strategy và contract version. Parser của dữ liệu Bronze tiếp tục nằm ở resource. Một đường render/create đọc TableSpec; validation chỉ đọc và chạy trước ghi. Bắt đầu bằng contract tương thích của KHLCNT, sau đó các resource và các bảng đang active theo [inventory](../refactor/table_inventory.md).

Tách bootstrap, validation và migration versioned. Migration tương thích như thêm cột nullable giữ các field ID cũ, có kiểm tra schema/spec trước và sau. Thay type/grain/identity cần thiết kế shadow rebuild. Các khai báo Core legacy cần đối chiếu physical/catalog usage trước bất kỳ thay đổi nào.

## Alternatives Considered

- Giữ các khai báo riêng và thêm validation tại từng runner. Chi phí chuyển thấp, còn rủi ro registry, partition và lineage lệch nhau.
- Sinh storage schema từ parser. Dễ dựng mới, ràng buộc storage vào payload nguồn và không diễn đạt grain, write strategy hay migration IDs.

## Consequences

R1 cần DDL parity strict, bootstrap repeatable, drift fail trước write, compatible migration giữ IDs và incompatible migration chặn. Các bảng cũ và dependency versions được giữ theo baseline. Quyết định chờ review trước R1.
