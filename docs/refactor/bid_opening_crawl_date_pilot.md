# Pilot bid_opening theo ngày cào

## Mục tiêu và phạm vi

Thử cách lưu lịch sử payload theo ngày hệ thống quan sát được kết quả mở thầu. Pilot tách riêng khỏi các phase sửa Silver và Gold. Bronze hiện tại, watcher, Dagster và các bảng phục vụ tiếp tục dùng đường cũ. Điểm vào pilot chỉ đọc PostgreSQL và Parquet đã commit, sau đó ghi vào Iceberg Hadoop warehouse tạm trên máy.

## Contract

- `crawl_date` là ngày Việt Nam của `ingested_at` gốc. Partition Iceberg dùng identity `crawl_date`. Replay dùng timestamp trong payload lineage của Bronze, không dùng ngày chạy lại pilot hoặc ngày commit.
- `notice_public_date` giữ `source_date` cũ của nhóm thông báo. Ngày mở thầu và công bố kết quả tiếp tục nằm trong payload gốc để Silver diễn giải riêng.
- Một luồng quan sát được phân biệt theo `source_id` (số thông báo Bronze) và `source_version` (có thể NULL). Lưu một dòng khi hash khác lần quan sát liền trước của cùng luồng. Cùng nội dung xuất hiện lại sau một trạng thái khác được giữ, nhờ đó lịch sử A → B → A vẫn đúng.
- ID quan sát xác định từ số thông báo, phiên bản và timestamp. Cùng định danh/timestamp với hai hash khác nhau là conflict và chặn batch. Payload đến muộn được chấp nhận nếu timeline đã ghi cho thấy đó là bản lặp; thay đổi cũ chưa từng thấy yêu cầu rebuild shadow theo thứ tự lịch sử.
- Lưu lại hash, JSON gốc, commit nguồn và lần chạy nguồn. View hiện hành trong pilot chọn quan sát mới nhất **trong cùng phiên bản thông báo**. Chọn giữa các phiên bản hoặc xác nhận tình trạng nghiệp vụ là quyết định riêng.

## Trình tự

1. Pin các commit lịch sử `bid_opening` của nhóm TBMT từ 01/05 đến 31/10/2026. Đọc các file đăng ký trong commit_files, kiểm schema cần thiết và đối chiếu số file/số dòng theo từng commit. Commit rỗng đóng góp 0 quan sát. Lưu tổng hợp và phạm vi timestamp thực tế.
2. Tạo contract bằng TableSpec, xây timeline thay đổi và ghi một transaction append Iceberg cho mỗi batch bằng writer duy nhất trong warehouse tạm. Tính view hiện hành từ timeline.
3. Chạy fixture kết quả về muộn, qua nửa đêm giờ Việt Nam, kỹ thuật đến trước tài chính, retry, conflict và A → B → A. Xác minh số bản ghi, payload và ngày vật lý bằng Iceberg.
4. Replay cohort sáu tháng và chạy lại chính input đã pin. Kiểm số quan sát và số luồng hiện hành bằng kỳ vọng độc lập. Dùng ngày cào thực tế trong record để báo độ phủ, kể cả khi phần lớn dữ liệu lịch sử được backfill trong một cửa sổ ngắn.
5. Review số liệu trước khi nối watcher live. Lượt live cần quyết định về polling từng thông báo, single-writer/fencing, recovery khi mất ACK, checkpoint tiến độ và cách Silver đọc observation mới. Chỉ xét chuyển serving sau thử nghiệm shadow live và đối soát nghiệp vụ.

### Lượt live sau pilot

1. Seed theo các thông báo đã biết. Watcher shadow đọc từng thông báo đến hạn, dùng adapter và DQ hiện tại, phân biệt chưa công bố, lấy được payload và lỗi nguồn. Khi phần tài chính chưa có, giữ lịch kiểm tra tiếp. Có thể tái dùng dữ liệu chi tiết vừa fetch vào shadow thay vì gọi API lần nữa.
2. Dùng một writer có fencing và checkpoint riêng. Ghi candidate vào Iceberg trước, cập nhật checkpoint watcher sau khi xác nhận kết quả commit. Nếu mất ACK, resolve observation ID và snapshot trước khi retry. Lần poll hash không đổi vẫn có thể cập nhật lịch polling. Chạy fixture lỗi trước append, sau append trước checkpoint và hai job đụng cùng scope.
3. Chạy song song với đường hiện tại trong một cửa sổ có cả gói mới lẫn gói đợi qua ngày. Đối chiếu identity, số vòng/phần kỹ thuật/tài chính, tỷ lệ lỗi và thời gian theo kịp nguồn. Chỉ chuyển Silver shadow sang input mới khi có policy phê duyệt về version, trạng thái một phần, corrections và date roles cho KPI.
4. Duyệt cutover riêng. Giữ các partition lịch sử, ghi nhận snapshot phục hồi và giữ đường đọc production cũ cho rollback. Không cần đổi tên partition lịch sử hàng loạt.

## Nghiệm thu dự kiến

| Tiêu chí | Bằng chứng yêu cầu |
|---|---|
| Ngày cào và ngày TBMT tách riêng | Kiểm timestamp UTC qua ngày Việt Nam và partition Iceberg thực |
| Bảo toàn chuyển trạng thái | Fixtures kỹ thuật → tài chính và A → B → A, kiểm hash/payload theo thứ tự |
| Retry và chống lặp | Cùng input chạy hai lượt, lượt hai không tạo snapshot hoặc dòng mới |
| Tính toàn vẹn đầu vào | File/row counts theo commit, thiếu file hoặc conflict chặn trước ghi dữ liệu |
| Pilot dữ liệu thật | Dùng toàn bộ commit trong cửa sổ nhóm TBMT đã chọn. Báo phạm vi ngày cào quan sát được, counts và chênh lệch |
| Triển khai live | Chờ review pilot, chưa thay DAG hoặc namespace đang phục vụ |

## Thực hiện và bằng chứng

Đã triển khai [TableSpec, append changes và latest theo phiên bản](../../src/procurement/watcher/observations.py), [lệnh replay có kiểm từng file](../../src/procurement/watcher/observation_replay.py) và [kiểm thử Iceberg](../../tests/unit/spark/r0/test_r0_iceberg_regressions.py). Lệnh tạo warehouse mới trong thư mục tạm và xóa thư mục đó khi kết thúc. Metadata nguồn đọc từ PostgreSQL trong transaction read-only; Parquet đọc qua S3A. Kiểm số file và tổng số dòng metadata theo commit, sau đó đối chiếu số dòng đọc theo từng file và ngày TBMT. Payload/hash được mang nguyên từ Bronze; pilot không đọc lại API nguồn để xác minh từng payload hoặc tính lại checksum object.

| Số liệu trên dữ liệu thực | Giá trị |
|---|---:|
| Cửa sổ ngày TBMT chọn để replay | 01/05–31/10/2026 |
| Ngày cào trong lineage của các quan sát đầu ra | 04/11–10/12/2026, có 6 ngày phân biệt |
| Commit / file Bronze đã pin | 243 / 243 |
| Commit rỗng trong cohort | 0 |
| Dòng Bronze đọc đủ | 73.415 |
| Quan sát thay đổi sau khi lọc lần đọc lặp | 59.230 |
| Phiên bản TBMT trong view latest | 56.063 |
| Dòng ghi thêm / snapshot mới khi chạy lại cùng input | 0 / 0 |

Timeline đầu ra khớp toàn bộ với phép tính độc lập theo ID, version, timestamp, hash và hai cột ngày. Cửa sổ sáu tháng ở đây là **cohort theo ngày đăng TBMT**. Lịch sử ingest trong cohort có 6 ngày cào phân biệt, vì vậy kết quả chưa đại diện cho sáu tháng chạy live liên tục. Manifest commit/file của lần chạy có SHA-256 `0aa19a41a1128a57c41aeef3c5e52b9bfd333cb9bb1adfe893b1e4fe66373105`.

| Tiêu chí | Trạng thái | Kết quả |
|---|---|---|
| Ngày cào và ngày TBMT tách riêng | PASS | Fixture qua nửa đêm Việt Nam kiểm cả giá trị cột và partition Iceberg |
| Phần kỹ thuật → tài chính, A → B → A | PASS | Lịch sử giữ chuyển đổi. View latest theo từng phiên bản trả lần quan sát gần nhất, chờ policy nghiệp vụ trước khi dùng cho Silver production |
| Retry và chống lặp | PASS | Fixture và dữ liệu thật đều thêm 0 dòng và giữ nguyên snapshot khi replay |
| Tính toàn vẹn và xu hướng lịch sử | PASS | Dòng/file đúng theo commit; conflict cùng timestamp và late-change chưa ghi chặn trước append |
| Live watcher/Dagster, Silver và serving | BLOCKED | Chờ review và shadow live với checkpoint tách biệt |
| Fast suite | PASS | 552 passed, 71 deselected, 42 warnings, exit 0 |
| Bộ Iceberg cục bộ | PASS. 6 passed, 3 xfailed, exit 0; ba xfail thuộc baseline G01/S01/O01 |
| Ruff, Pyright và `git diff --check` | PASS | Pyright chạy trên hai module pilot |

### Lệnh chạy lại

Chạy từ root dự án với JDK 21, Spark 4.0.0 và Iceberg 1.10.0. Cấu hình đọc PostgreSQL/S3 lấy từ `.env`. Khi dùng các JAR có sẵn, đặt `PILOT_JARS` thành danh sách Iceberg Spark runtime, Iceberg AWS bundle và Hadoop S3A runtime/dependencies pin trong Spark settings, ngăn cách bằng dấu phẩy.

```bash
export SPARK_LOCAL_IP=127.0.0.1
export PYSPARK_SUBMIT_ARGS="--jars $PILOT_JARS pyspark-shell"
uv run --locked --no-sync python -m procurement.watcher.observation_replay \
  --bundled-jars --start 2026-05-01 --end 2026-10-31
uv run --locked --no-sync pytest --ignore=tests/unit/spark
uv run --locked --no-sync pytest -m integration -rxX tests/unit/spark/r0
```

Đặt `R0_ICEBERG_JAR` cho lệnh pytest tích hợp theo cấu hình CI. Nếu chạy bằng JAR do Spark settings tự resolve, bỏ `--bundled-jars` và dùng runtime Spark/package versions hiện có.
