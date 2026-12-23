# Benchmark backfill Bronze → Silver → Gold trên K3s · 23/12/2026

**Backfill trọn năm 2025 mất 13 phút 47 giây với 1 worker và 12 phút 6 giây với 2 worker.** Worker thứ hai chỉ nhanh hơn 1,14 lần nên cấu hình hợp lý là 1 worker.

| Năm 2025 | Bronze → Silver | Silver → Gold | Tổng |
|---|---:|---:|---:|
| Trước tối ưu, 2 worker (4 GB) | 1.614,9 s | 142,6 s | 1.757,5 s |
| Sau tối ưu, 2 worker (3 GB) | 586,0 s | 140,5 s | 726,4 s |
| Sau tối ưu, 1 worker (3 GB) | 655,7 s | 171,4 s | 827,0 s |

| Sau tối ưu | 1 worker | 2 worker |
|---|---:|---:|
| Tăng tốc, hiệu suất | 1 lần, 100% | 1,14 lần, 57% |
| Bản ghi/giây ở chặng Silver | 3.030 | 3.390 |
| MB Bronze/giây ở chặng Silver | 5,2 | 5,8 |
| CPU worker bận | 55% | 40% |
| Dữ liệu trao đổi giữa hai máy | 0 | 6,2 GB |

Mỗi worker có 6 nhân. Đầu vào là 1.986.783 bản ghi Bronze của sáu loại dữ liệu. CPU không phải nút thắt ngay cả với 1 worker. Phần lớn thời gian còn lại là máy điều phối lên kế hoạch và ghi bảng, thêm worker không rút ngắn được.

## Đã tối ưu gì

- Kết quả bóc JSON được lưu tạm và dùng chung cho mọi bảng con của một lô (`silver/common/reuse.py`). Trước đó mỗi bảng con bóc lại từ đầu.
- Backfill gom lô theo quý thay vì theo tháng, từ 72 còn 24 lô mỗi năm. Chạy hằng ngày không đổi.
- Spark gom 100 bản ghi mỗi lần khi lưu tạm, thay vì 1.000. Có payload nặng tới 19 MB trong khi trung vị là 8 KB, nên gom nhiều làm worker hết bộ nhớ.

## Kiểm chứng

So từng dòng với Silver đang phục vụ: 20/21 bảng khớp. `contract_revision` đủ nội dung nhưng ít hơn 9 dòng, vì cùng một bản ghi nạp lại ở hai tháng trong một quý nay chỉ giữ một. Số dòng 13 bảng Gold bằng nhau ở mọi lượt.

## Giới hạn

- Mỗi cấu hình chạy một lần, nên các tỷ lệ là tương đối.
- Lượt 1 worker đã có thay đổi gom 100 bản ghi, lượt 2 worker thì chưa.
- `mart_province_cluster` không nằm trong phép đo vì cần đủ 2023–2025.
- Toàn bộ 2022–2026 có 8,3 triệu bản ghi. Nhân theo số bản ghi thì 1 worker cần khoảng 59 phút và 2 worker khoảng 52 phút. Đây là ước lượng, chưa chạy thật.

## Chạy lại

```sh
infra/bench/run.sh 1 2025-01-01 2025-12-31 artifacts/k3s_benchmark/lan-moi
python3 infra/bench/summary.py artifacts/k3s_benchmark/lan-moi
```

Script dựng kho, database và cụm Spark tạm, chỉ đọc Bronze thật, và xóa hết khi xong. Nên tắt Trino và Superset trong lúc đo để đủ RAM.
