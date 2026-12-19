# Bàn giao Procurement Lakehouse · 19/12/2026

**[Cutover chính thức 19/12/2026](cutover.md)** · [Bằng chứng](runtime/cutover.json). Dùng compose.yaml, .env và infra/live/run.sh. Dagster đang chạy ba lịch, Superset phục vụ dashboard 18. Không chạy song song Compose R5 vì trùng volume. Giữ cả volume, backup và working tree.

**Mốc trước R5 Final.** [Báo cáo](r5_6_7_8.md) · [Số liệu](runtime/r5_6_7_8.json).

[R5.4–R5.5](r5_4_5_5.md) đã kiểm đường ghi Bronze, NSO, 21 bảng Silver VNEPS và refresh rỗng trên mẫu Docker cô lập. Dùng replay_scope với catalog silver và namespace shadow riêng. ID release thử nghiệm đã hết hiệu lực. Chưa đổi production. Đã kiểm coverage 2026 đến tháng 10 trên R0. Còn mở quyết định S02/G07, parity toàn cửa sổ và recovery trên K3s. Dừng trước R6.

[R5.3 storage](r5_3_storage.md) và [kiểm kê](runtime/r5_3_storage.json). Chỉ chuyển file theo commit PostgreSQL, bỏ qua 34 file đã đủ nội dung và giữ riêng 13 file có 17 dòng khác biệt. Không xóa nguồn.

 [R5.2 kiểm thử vận hành](r5_2_readiness.md) · [Bằng chứng](runtime/r5_2_readiness.json). NO-GO cho production. Đã kiểm backup PostgreSQL, tải Trino, Superset sau restore và sửa guard Dagster trong repo. V4 mới đến hết 2025. Lịch Dagster hiện tại vẫn dùng Gold cũ. Chưa bật lịch hay chuyển route. Xem [R5.1](r5_1_parity.md) về giới hạn dữ liệu thực và [R5](r5_complete.md) về dashboard. Kiểm tra working tree trước khi tiếp tục.

## Khi đổi tài khoản

- Mở đúng thư mục `<repo>`. Branch `main`, HEAD lúc bàn giao `f64570d1cc52d28005798c05d777e6ba1cfb3181`. **Nhiều thay đổi chưa commit**, gồm source, test, tài liệu và artifacts chưa được Git theo dõi. Chỉ clone HEAD sẽ thiếu công việc. Giữ nguyên thư mục, không reset, clean, stash hay khôi phục file đã xóa theo Git một cách tự động.
- Chạy `git status --short` và `git log -1 --oneline`. Đọc AGENTS.md nếu có. Lúc bàn giao không thấy file ở gốc. Không phụ thuộc lịch sử chat, quyền Docker phiên cũ hoặc file tạm trong /tmp. Không sao chép thông tin đăng nhập vào chat.
- Người dùng muốn trao đổi tiếng Việt, làm gọn theo từng bước, ưu tiên chính xác, đơn giản, dễ bảo trì và khôi phục. Ghi bằng chứng PASS/FAIL/BLOCKED từng phase. Chỉ đọc nguồn hiện hành. Ghi vào shadow mới, không tự xóa dữ liệu, bảng, snapshot, đổi nghiệp vụ, đổi công nghệ, chạy maintenance, đổi Bronze hoặc bật lịch production. R6 cần phê duyệt riêng.
- Tài liệu tham khảo ở `$HOME/Bản tải về` gồm `procurement_lakehouse_audit.docx`, `silver_gold_refactor_plan.md`, `gold_v4_data_model_kpi_spec.md`, `nso_datasets.zip`. Xem [master plan](REFACTOR_IMPLEMENTATION_PLAN.md), [hợp đồng KPI](TABLE_AND_KPI_CONTRACTS.md), [nghiệm thu](MIGRATION_AND_ACCEPTANCE_PLAN.md) khi cần. Tài liệu là tham khảo, cần đối chiếu code và dữ liệu.

## Lịch sử đến R5 ban đầu

- Silver giữ dữ liệu cũ khi refresh rỗng, receipt `SKIPPED_EMPTY`. Pilot bid_opening theo ngày cào chưa nối watcher live. R3 có đường fallback rebuild khi thiếu bằng chứng xác định phạm vi. Giữ fallback an toàn.
- R4 có F01–F08, DM01–05, V02–05, E01/E02 ở các mức kiểm thử shadow. KQLCNT ngoài mạng có thể thiếu TBMT do đấu thầu bên ngoài rồi công bố kết quả. Mẫu đã kiểm có 362.373 kết quả không khớp, đều ngoài mạng và thiếu notifyId. Không ép nối hay loại khỏi tổng quốc gia. [Quy tắc gán tỉnh](r5_e02_shadow.md) ưu tiên địa điểm gói, chỉ dùng TBMT duy nhất khi đủ điều kiện. Không phân bổ tùy ý gói đa tỉnh hoặc thiếu địa điểm.
- NSO đã triển khai một bảng Silver `nso_observation`. [VN_34](r4_vn34_2020.md) cho toàn kỳ 2023–2025, giữ lịch sử nguồn 63 tỉnh. GRDP giá so sánh 2010 lấy mức 2020 từng tỉnh cũ, nhân chuỗi V03.10/100 rồi cộng mức trước khi tính tăng trưởng. Đánh dấu 23 tỉnh hợp nhất là ước tính. PL.V02.31 cho thất nghiệp, V02.01 cho dân số. Chưa công bố M04 đang nhận thầu, S09 tiết kiệm đã xác minh, P08 GRDP/người giá hiện hành. Chưa nghiệm thu mọi lát cắt theo ngành, loại hình, khoảng ngày.
- R5 có 13 snapshot Silver, 36 tháng và 941.509 kế hoạch. Bốn bảng phục vụ gồm `v4_country_year` 3 dòng, `v4_province_year` 102, `v4_country_month` 36, `v4_bidder_cohort` 6. CR10/HHI theo lượt trúng đã xác định bên nhận. Cohort quan sát từ 2023. Không cộng distinct nhà thầu qua tháng.
- 581 test nhanh, 3 Spark chuyên biệt, 2 hồi quy Iceberg G01/S01 đạt. NO_OP, thêm năm, sửa trên bản tổng hợp, chặn thiếu tháng, rollback, đọc lại 147 dòng từ backup đạt. Superset 150 truy vấn API trên ba phiên bản. Chromium bản tĩnh 50/50 biểu đồ, 6 tab. Đã sửa bộ lọc năm tỉnh bằng defaultDataMask, kiểm đủ 34 dòng mỗi biểu đồ tỉnh. P95 một lượt mở 2,63 giây. Chưa có benchmark tải đồng thời.
- [ZIP Superset](../../artifacts/superset/procurement-v4.zip) là bản nháp tĩnh dùng Trino VALUES. [CSV](../../artifacts/v4-data.zip) và [backup](../../artifacts/v4-serving-backup.zip) chỉ có bốn bảng tổng hợp. Đã xác minh ba SHA-256 theo JSON R5. Stack tạm đã thu dọn. Không dùng lại ID snapshot output tạm. Bản 24 biểu đồ là mốc cũ.

## Kế hoạch cũ trước R5 Final

1. **[R5.1 đã qua thử nghiệm có kiểm soát](r5_1_parity.md).** Đã kiểm 29 lượt đọc trên 13 bảng, chưa phát hiện cặp pin thay đổi thật trong kỳ. Đã thử sửa và rút kế hoạch trên Iceberg tạm, kiểm lỗi trước và sau publish, rollback và khôi phục. Không cần lặp lại nếu chưa có pin mới. Ưu tiên phạm vi 2026 ở mục 3. Khi có thay đổi thật, đọc [SQL so snapshot](../../tests/validation/gold_v4_snapshot_delta.sql) và kiểm refs chỉ đọc. Ba snapshot award_lot đã so theo số dòng chỉ chênh ngày 01/11/2026, ngoài kỳ V4. So thêm khóa và nội dung để bắt sửa giữ nguyên số dòng. Tìm hai bộ pin nhất quán có sửa hoặc rút trong 2023–2025. Nếu không có, ghi BLOCKED cho lịch sử thực và dùng bản sao cô lập để thử sửa, rút, đổi tháng. Không chờ hoặc đào quá sâu.
2. Dùng cùng cutoff và NSO. Chạy bộ A, đổi sang B với cache cũ, tính lại B độc lập bằng cache mới. So cả bốn bảng theo khóa, số lần xuất hiện và giá trị, không bỏ qua chênh lệch tiền. Kiểm retry, thiếu tháng, refresh rỗng, lỗi trước/sau publish và rollback. Tách rõ bằng chứng fixture với dữ liệu thật. Ghi báo cáo mới trong docs/refactor và JSON trong runtime.
3. Theo [danh sách trước R6](r5_2_readiness.md), chuẩn bị coverage 2026, job V4 cô lập, bảo vệ snapshot, khôi phục độc lập, quyền và cảnh báo. Không chạy lại các benchmark đã đạt nếu đầu vào chưa thay đổi. Đối chiếu các gate R0–R3 còn mở gồm S02/G07, Silver manifest và full-window parity. Cửa sổ replay 2026 bên dưới thuộc kiểm thử pipeline cũ, không trộn vào dashboard 2023–2025.
4. Tổng hợp go/no-go cùng rủi ro và rollback. Dừng trước R6 để người dùng duyệt. Không chuyển route hoặc ghi namespace đang phục vụ.

## Điểm vào và cách chạy

Trong `src/procurement/`, đọc `gold/annual_v4.py` cho cache bốn nhóm plans, awards, dashboard, rounds, `gold/marts/trends_v4.py` cho KPI, `gold/marts/serving_v4.py` cho kiểm tra và WAP, `gold/control/releases.py` cho PostgreSQL manifest, `gold/control/v4_backup.py` cho backup và `bi/superset_v4.py` cho bundle. NSO nằm ở `silver/nso/` và `gold/core/economy.py`. Đổi logic thì tăng phiên bản khóa cache. Khi đổi release_id có thể phải ghi lại mọi năm.

Dùng Java 21, Spark 4, Iceberg 1.10.0 và môi trường .venv hiện có. Chuẩn bị biến bên dưới rồi đọc [hướng dẫn chạy lại](r5_complete.md#chạy-lại) về JAR và Docker. Kiểm tra file nguồn và các pin còn đọc được trước khi chạy nặng.

```bash
export NSO_DATASETS_ZIP="$HOME/Bản tải về/nso_datasets.zip"
export NSO_ANCHOR_CSV="$PWD/artifacts/grdp_gia_so_sanh_2010_63_tinh_2015_2021.csv"
export PYTHONPATH=src:. SPARK_LOCAL_IP=127.0.0.1
.venv/bin/pytest -q --ignore=tests/unit/spark
```

Đặt V02.01.xlsx và PL.V02.31.xlsx cạnh ZIP. Bài thử Docker `tests/validation/run_v4_shadow.sh` cần tạo đủ bốn nhóm trước, dùng dịch vụ tạm và tự thu dọn. Đừng chạy bootstrap production để thử.

## Lịch sử kiểm thử R0–R4 theo từng thời điểm

| Phần | Trạng thái | Bằng chứng |
|---|---|---|
| R0 baseline | Inventory vật lý PASS. Tổng thể còn BLOCKED ở bảo toàn snapshot/backup cho replay tích hợp và duyệt grain đích | 48/48 bảng đúng contract. Ba lỗi G01, S01, O01 tái hiện trên Hadoop Iceberg tạm. REST/S3 đã hoạt động sau khi khởi động lại SeaweedFS trên volume cũ, sau khi Tailscale có IP. [R0](r0_report.md) · [Snapshot và counts](runtime/runtime_count_summary.json) |
| R1 phần Silver | PASS cho phần đã làm | 21 bảng của sáu resource dùng TableSpec/validate trước ghi. KHLCNT khớp multiset 2.188.948 dòng qua WAP từ Silver snapshot đã pin. Replay Bronze→Silver có bằng chứng bổ sung ở R2. [R1 Silver](r1_silver_report.md) |
| R2 correctness Silver | PASS cho S01 theo chính sách giữ dữ liệu và S03 trong phạm vi đã test | Receipt `SKIPPED_EMPTY`, không stage ngày rỗng trong mixed batch. Kiểm manifest/file/date/schema và đối soát WAP theo ngày. S02 chờ chốt identity và grain. [R2 Silver](r2_silver_report.md) |
| Pilot bid_opening theo ngày cào | PASS ở shadow replay; watcher live chưa nối | 243 commit, 243 Parquet và 73.415 dòng Bronze của nhóm TBMT tháng 5–10/2026 cho 59.230 quan sát thay đổi; retry thêm 0 dòng và không tạo snapshot. Timestamp gốc chỉ phủ sáu ngày cào từ 04/11 đến 10/12/2026. [Pilot và kế hoạch live](bid_opening_crawl_date_pilot.md) |
| R1 phần Gold | PASS trên shadow và catalog chỉ đọc | 10 Core và 17 Mart dùng TableSpec chung. Mẫu dữ liệu thật từ 12 bảng Silver khớp cả 27 bảng đầu ra. Chạy đủ cửa sổ sáu tháng vẫn là gate trước cutover. [R1 Gold](r1_gold_report.md) |
| R3 · G01 | PASS trên fixture Iceberg shadow | Ba input award thay đổi thì Gold rebuild từ snapshot đã pin. Ca sửa và bỏ lô dời tháng khớp full rebuild ở 27 bảng. Cần đo chi phí trên dữ liệu thật. [G01](r3_g01_award_correction.md) |
| R3 · O01 | PASS với Gold rebuild và Trino đọc theo manifest trên shadow | PostgreSQL chốt 27 output refs trong một transaction. Fault injection, mất ACK và rollback đạt trên Trino thật. [O01](r3_o01_release_shadow.md) |
| R3.1 · Gold incremental và Superset | PASS trên fixture và stack tích hợp shadow | NO_OP theo fingerprint hoặc fallback rebuild từ Silver snapshots đã pin. Cả 27 bảng khớp rebuild độc lập. Hai bundle Superset import song song và cache riêng theo release. Silver multi-table manifest và kiểm quy mô vẫn mở. [R3.1](r3_1_gold_incremental_manifest.md) |
| R3.2 · Scope safety và quality | PASS cho fallback, history guard và gate trên shadow | 14 Iceberg PASS, 1 XFAIL cho main reader cũ. Gate chặn bù sai giữa VND/USD, rebuild khi child/delete/đổi range chưa xác định được phạm vi. Scoped replacement còn thiếu bằng chứng S02/G07 và full-window parity. [R3.2](r3_2_gold_scope_safety.md) |
| R4 · Địa giới | [VN_34](r4_vn34.md) | Gold V4 mặc định 34 tỉnh. [Đầu vào NSO](NSO_VN34_CHECKLIST.md). |
| R4 · E01/E02 | [PASS shadow 2023–24](r4_annual_economy.md) | 126 khóa tỉnh–năm. P08 chưa mở. VN_63 đã ghép đủ 63 tỉnh sau kiểm Huế. Chưa phát hành. |
| R4 · Gold Mart | [DM01, DM02, DM04, V02, V03 và V05](r4_dashboard_marts.md) | Đối soát theo đúng ngày từng sự kiện. M04 và tổng L05 chờ bảng mã. |
| R4 · F05 theo KQLCNT và Mart | [Đối soát 6 tháng](r4_result_market.md) | DM03 và DM05 ở shadow. M06 YTD thiếu tháng 1–4. |
| R4 · F04–F08 | PASS shadow theo TBMT | [Báo cáo chung và quyết định cần duyệt](r4_selection_f04_f08.md). M06 toàn thị trường và S09 còn BLOCKED. |
| R4 · F03 | PASS đối soát shadow | [F03, M03 và M08](r4_notice_market.md). Còn 4.462 TBMT chưa nối gói theo ID. |
| R4 · F01 và liên kết F02 | PASS đối soát shadow | [Cửa sổ 6 tháng](r4_plan_market.md) khớp Trino, 262.910 kế hoạch và 556.432 gói. M01, M02 quan sát và M07 thử nghiệm. |
| R4.N · Silver v2 | PASS shadow | [11 cột, overwrite toàn bộ sáu workbook](r4_nso_silver_v2.md). Dùng CLI release ở shadow mới. |
| R4.N · Release | PASS shadow | [6 workbook, F09 và phần NSO của E01/E02](r4_nso_release.md). 2.328 dòng, 84 NULL. Rollback theo ID. |
| R4.N · NSO địa phương | PASS pilot Iceberg tạm | [V03.10, V03.12, V02.63](r4_nso_geo.md) cùng V04.02 đạt 1.696 dòng, replay NO_OP. |
| R4.N · NSO V04.02 | PASS pilot Iceberg tạm | 32 dòng từ workbook thật, 1 NULL, replay giữ snapshot, phiên bản chỉnh giữ riêng bằng file hash. Pilot đầu tiên trước khi có release. [V04.02](r4_nso_v0402_pilot.md) |

## Quyết định cần giữ

- Mỗi thay đổi chạy fixture nhỏ trước; dùng cửa sổ sáu tháng 01/05–31/10/2026 cho replay trước khi mở rộng. Cửa sổ một năm dự kiến 01/11/2025–31/10/2026 cho đối soát trước cutover. Pin cùng input, so giá trị và multiplicity theo grain; bổ sung fixture cho đổi năm, đến muộn và xóa scope.
- Bronze có 1.800 commit rỗng hiện hành trong sáu resource, chưa quan sát trường hợp commit có dữ liệu bị thay bằng commit rỗng. Trong số đó 886 có `verification.search_items = 0`; 914 không lưu trường này. Tách `missing commit`, `committed empty` và `input không hợp lệ`. Quyết định của người dùng là Silver tuyệt đối giữ dữ liệu hiện tại khi refresh rỗng, kể cả tháng có ngày rỗng xen ngày có dữ liệu. Chưa thay quy tắc publish Bronze.
- `bid_opening` hiện phân ngày theo ngày đăng TBMT. Watcher seed các thông báo đang chờ và refresh nhóm ngày đó khi có kết quả mới. Pilot giữ ngày đăng để truy tìm nguồn, dùng ngày Việt Nam của `ingested_at` để partition, giữ timestamp sự kiện trong payload, và lưu theo chuỗi thay đổi hash từng notice/version. Latest của pilot chỉ là quan sát cuối **trong từng phiên bản**, chưa phải canonical selection xuyên phiên bản. Watcher/Dagster và serving hiện tại vẫn dùng đường cũ.
- Bằng chứng từ catalog thực gồm 69 `contract_revision.revision_id` trải qua nhiều ngày, 52 ngày `bid_opening` có receipt Silver trỏ commit khác Bronze hiện hành và một ngày `contractor_result` có receipt chưa PUBLISHED. Dùng số liệu này để chọn fixture, chưa coi là bằng chứng KPI sai. [Inventory và coverage](table_inventory.md#đối-chiếu-catalog-vật-lý-ngày-17122026)
- Các ADR 0006–0009 đang Proposed. Thử thay đổi trong shadow; không thay nghiệp vụ, xóa bảng, ghi namespace hiện tại, nâng công nghệ hay cutover khi chưa được duyệt. Hoãn compaction Iceberg cho đến khi kiểm xong correctness và bảo vệ được snapshot phục hồi.
