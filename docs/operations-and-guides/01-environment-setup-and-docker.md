# Môi trường chạy ba bucket

Máy đang dùng Docker Compose cho SeaweedFS, Trino, hai PostgreSQL và Superset. Dagster chạy bằng systemd của người dùng trên host. Spark dùng Java 21 và cấu hình master trong `.env`.

## Chuẩn bị

- Dùng Python tương thích [pyproject.toml](../../pyproject.toml). Từ thư mục gốc, chạy `uv sync --locked --extra orchestration --extra spark --extra dev`. Không thay thế môi trường khi job đang chạy.
- [.env.example](../../.env.example) là mẫu. Dùng đường dẫn tuyệt đối cho `DAGSTER_HOME`, `V4_RELEASE_DIR` và watcher. Không ghi đè `.env` hiện có. Không đưa khóa, dữ liệu và bản sao lưu vào Git.
- [CLI](../../src/procurement/cli/lakehouse.py) kiểm tra bốn JAR Spark/Iceberg và S3 trong `~/.ivy2.5.2/jars`. Giữ phiên bản tương ứng với Spark của dự án.
- [Compose](../../compose.yaml) gắn volume hiện có. Khi chuyển máy cần khôi phục warehouse, metadata, trạng thái Dagster, watcher, thư mục release và Superset trước khi bật lịch. Không khởi tạo volume trống để thay cho kho đang phục vụ.

## Kiểm tra

```bash
docker compose config --quiet
docker compose ps
systemctl --user status procurement-dagster.service
infra/live/run.sh verify
```

Trên máy đã cấu hình, dùng `docker compose up -d` khi cần khởi động các dịch vụ và `bash infra/live/install-user-service.sh` để cài service Dagster nếu chưa có. Tránh khởi động stack cũ cùng volume.

| Dịch vụ cục bộ | Cổng |
|---|---|
| [Filer](http://127.0.0.1:8888/buckets/) | 8888 |
| S3 API | 38333 |
| Iceberg REST | 38181 |
| PostgreSQL procurement_green | 35432 |
| Trino | 38085 |
| [Dagster](http://127.0.0.1:3000/) | 3000 |
| [Superset](http://127.0.0.1:8088/superset/dashboard/21/) | 8088 |

Filer có thể ghi, đổi tên và xóa trực tiếp. Chỉ dùng để xem. Thay đổi file từ Filer sẽ bỏ qua quy trình commit của Bronze hoặc Iceberg. Cổng 8888 chỉ bind loopback.
