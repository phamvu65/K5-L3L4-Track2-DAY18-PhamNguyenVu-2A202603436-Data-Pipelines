# Báo cáo cá nhân — Lab 18: Data Pipelines (CDC, Outbox và Crash/Replay)

## 1. Thông tin

- **Họ và tên:** Phạm Nguyên Vũ
- **MSSV:** `2A202603436`
- **Lớp:** K5 · L3/L4 · Track 2 · Day 18
- **Repo bài nộp:** `K5-L3L4-Track2-DAY18-PhamNguyenVu-2A202603436-Data-Pipelines`
- **Commit được nộp:** `12bc476` (code M1–M5 & log kiểm thử; commit báo cáo hoàn thiện nằm kế tiếp trên nhánh `main`)
- **Môi trường thực thi thực tế:** Python `3.14.0`, `pytest 9.2.0`, hệ điều hành `Windows-11-10.0.26300-SP0` (cài đặt và chạy hoàn toàn cục bộ, không dùng API key hay Docker).

---

## 2. Tóm tắt cách làm

Bài thực hành hoàn thiện toàn bộ 5 Core Milestones (7 hàm TODO) trong [`lab/src/template.py`](../../lab/src/template.py) trên bộ dữ liệu tổng hợp LogiX-VN:

1. **Luồng CDC → Outbox → Sink:**
   - **M1 (Delete Visibility):** Đối chiếu `extract_nightly_batch()` (chỉ đọc trạng thái cuối hiện tại) với `read_cdc_events()` (đọc WAL qua replication slot `logix_m1_slot`), thu đủ trạng thái trung gian, sự kiện xóa `op="d"` và bản ghi `tombstone` (`value=None`).
   - **M2 (Transactional Outbox & Keyed Routing):** Đặt lệnh ghi `cod_shipments` và `outbox_events` trong cùng một ACID transaction (`with db.transaction():`) để triệt tiêu lỗi Dual Write; mô phỏng Debezium Outbox `EventRouter` định tuyến theo `aggregatetype` và đặt Kafka key = `aggregateid` để bảo toàn thứ tự trong cùng partition.
   - **M3 (Crash-and-Replay Proof):** Cài đặt consumer ngữ nghĩa **at-least-once** (ghi sink trước, chỉ commit `highest_offset + 1` sau khi batch kết thúc không crash; bỏ qua an toàn tombstone `value=None`). Thực hiện đủ **4 lượt đối chứng**: Merge Golden (không crash), Merge Crash & Replay, Append Baseline (không crash), và Append Crash & Replay để tách biệt rõ sai số do bản chất append-only với sai số phát sinh thêm do replay.
   - **M4 (Replication Slot Hygiene):** Diễn tập tạm dừng connector trong lúc phát sinh tải ghi ngoài publication (`audit_noise`), ghi nhận cảnh báo phình WAL, sau đó phục hồi bằng **Heartbeat** (tiến `confirmed_flush_lsn`) và **Drop Slot + Reclaim WAL**.
   - **M5 (Schema Evolution `BACKWARD`):** Cài đặt bộ kiểm duyệt tương thích ngược trên `LocalSchemaRegistry`, chấp nhận thêm cột có `default` (`v2`) và từ chối thêm cột `required=True` không `default` (`v3`) hoặc đổi kiểu dữ liệu (`v4`).

2. **Giới hạn của môi trường mô phỏng:**
   - `SourceDatabase` sử dụng SQLite in-memory; bảng `wal_log`, `replication_slots`, `LocalKafkaBroker` và `LocalSchemaRegistry` là mô hình giảng dạy nhằm tái hiện ngữ nghĩa WAL/LSN, partition ordering, offset commit và schema check một cách tất định (deterministic).
   - Mô phỏng này không thay thế việc vận hành cụm PostgreSQL (`pgoutput`), Kafka KRaft, Debezium Connect hay Avro Schema Registry thực tế (không có mạng phân tán, rebalance consumer group, disk I/O thực tế hay full Avro schema resolution).

---

## 3. Kết quả và bằng chứng

- **Mã nguồn bài làm:** [`../../lab/src/template.py`](../../lab/src/template.py)
- **Log kiểm thử Core (Autograder):** [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt) — `10 passed in 0.09s`
- **Log kiểm thử Edge Cases & FROZEN:** [`../../lab/results/pytest-edge.txt`](../../lab/results/pytest-edge.txt) — `18 passed in 2.58s`
- **Kiểm tra toàn vẹn tệp khóa:** `python lab/tools/check_frozen.py` → `FROZEN OK: 17/17 protected files match.`

### M1 — Delete Visibility (`run_delete_visibility_drill`)

- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m1 -v` (2/2 passed; log tổng hợp tại [`pytest-core.txt`](../../lab/results/pytest-core.txt)).
- **Kết quả quan sát thực tế:**
  - **Nightly Batch:** Trả về `9` vận đơn (từ 10 vận đơn khởi tạo ban đầu); `batch_saw_delete = False` (`LX-DEL-001` hoàn toàn biến mất khỏi bảng) và `batch_saw_intermediate_failed = False` (vận đơn `LX-HOP-001` chỉ còn trạng thái cuối `COD_COLLECTED`, mất dấu `DELIVERY_FAILED`).
  - **Log-based CDC:** Thu được đầy đủ `1` sự kiện delete (`op="d"`, `before.shipment_id="LX-DEL-001"`, `after=None`), `1` bản ghi tombstone (`key="LX-DEL-001"`, `value=None`), và trọn bộ lịch sử chuyển trạng thái của `LX-HOP-001` theo đúng thứ tự LSN: `['CREATED', 'IN_TRANSIT', 'DELIVERY_FAILED', 'COD_COLLECTED']`.
- **Giải thích:** Nightly batch chỉ chụp trạng thái cuối của bảng OLTP tại thời điểm truy vấn nên không thể phát hiện hard delete hoặc các trạng thái trung gian bị ghi đè trong ngày. Ngược lại, đọc WAL qua replication slot giữ nguyên toàn bộ chuỗi sự kiện đã commit; việc kiểm tra `isinstance(e["value"], dict)` trước khi đọc `op` giúp xử lý an toàn tombstone `value=None`.

### M2 — Transactional Outbox (`write_order_and_outbox_atomic`, `route_outbox_event`)

- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m2 -v` (3/3 passed; log tại [`pytest-core.txt`](../../lab/results/pytest-core.txt)).
- **Kết quả quan sát thực tế:**
  - **Trường hợp thành công (`fail_after_order=False`):** Trả về `True`; `cod_shipments` có `1` dòng, `outbox_events` có `1` dòng với `aggregateid="LX-OBX-01"`.
  - **Trường hợp tiêm lỗi giữa transaction (`fail_after_order=True`):** Ném `RuntimeError("Simulated mid-tx failure after inserting order")`; SQLite tự động rollback toàn bộ transaction, cả hai bảng `cod_shipments` (`0` dòng) và `outbox_events` (`0` dòng) đều rỗng, không phát sinh dữ liệu mồ côi (orphan order).
  - **Outbox Event Router:** Định tuyến 3 sự kiện của `LX-KEY-99` (`CREATED`, `IN_TRANSIT`, `COD_COLLECTED`) vào đúng topic `logix.outbox.event.Shipment`, key `LX-KEY-99`, cùng vào 1 partition duy nhất (`{4}`), kèm headers `{'event_id': 'evt-1', 'event_type': 'ShipmentCREATED'}` và payload JSON đã được parse thành dict.

### M3 — Crash-and-Replay Proof (`consume_batch_with_sink`, `run_crash_and_replay_proof`)

- **Lệnh kiểm tra:**
  - `python lab/tools/test_lab.py lab/tests/autograder -k m3 -v` (2/2 passed; log tại [`pytest-core.txt`](../../lab/results/pytest-core.txt))
  - `python lab/tools/test_lab.py lab/tests/test_edge_cases.py -v` (5/5 passed; log tại [`pytest-edge.txt`](../../lab/results/pytest-edge.txt))
- **Bảng đối chứng 4 lượt chạy thực tế (`crash_after_n=4` trên `lab/raw-data/logix_cod_events.jsonl`):**

| Lượt đối chứng | Kiểu Sink | Crash/Replay | Số dòng (`count`) | Tổng tiền COD (VND) | SHA-256 Checksum | Khớp Golden? |
|---|---|---|---:|---:|---|---|
| **1. Golden Run** | `merge` | Không crash | **5** | **2,650,000** | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` | Chuẩn đối chiếu |
| **2. Merge Crash & Replay** | `merge` | Crash sau 4 msg → Replay | **5** | **2,650,000** | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` | **Khớp 100%** (`merge_matches_golden=True`) |
| **3. Append Baseline** | `append` | Không crash | **12** | **7,850,000** | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` | Lệch do kiểu sink |
| **4. Append Crash & Replay** | `append` | Crash sau 4 msg → Replay | **16** | **10,900,000** | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` | **Sai lệch nặng** (`append_corrupted=True`) |

- **Phân tích tách biệt sai số do kiểu Sink và sai số do Replay:**
  - Dataset gồm 14 dòng: 6 sự kiện tạo mới (`LX-2001`..`LX-2006`), 5 sự kiện cập nhật (`u`, trong đó `LX-2002` `lsn=109` bị gửi trùng retry 2 lần), 1 sự kiện xóa `op="d"` (`LX-2003`) và 1 tombstone (`LX-2003`, `value=None`). Tổng cộng có **12 sự kiện `c`/`u`** và **5 vận đơn còn hiệu lực** (tổng COD = `500k + 850k + 350k + 950k + 0 = 2,650,000 VND`).
  - **Sai số do bản chất Append Sink (khi chưa có crash):** Ngay cả ở lượt Append Baseline không crash, sink đã ghi **12 dòng** với tổng **7,850,000 VND** (tăng thêm 7 dòng và +5,200,000 VND so với Golden) vì append lưu toàn bộ các bản ghi `u`, bản ghi retry trùng `lsn=109`, và không thể xóa bản ghi `LX-2003` khi nhận `op="d"`.
  - **Sai số tăng thêm do Crash & Replay:** Khi consumer crash sau 4 thông điệp đầu trước khi commit offset và replay từ offset `0`, Append Sink ghi đè/chèn lặp thêm đúng **4 dòng** (`replay_extra_rows = 16 - 12 = 4`), đẩy tổng COD tăng thêm **+3,050,000 VND** lên **10,900,000 VND**.
  - Ngược lại, **Merge Sink** giữ nguyên chính xác **5 dòng**, **2,650,000 VND** và cùng mã băm **SHA-256** nhờ `ON CONFLICT(shipment_id) DO UPDATE ... WHERE excluded.last_lsn >= cod_settlement.last_lsn` kết hợp `_delete_lsn` watermark (ngăn replay làm sống lại `LX-2003`).

### M4 — Replication Slot Hygiene (`run_slot_hygiene_drill`)

- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m4 -v` (1/1 passed; log tại [`pytest-core.txt`](../../lab/results/pytest-core.txt)).
- **Kết quả quan sát thực tế (`wal_alert_threshold_bytes=32768`, `noise_writes=12`):**
  - Khi pause connector và ghi 12 noise events (mỗi event `4096` bytes + metadata WAL): `lag_while_paused_bytes = 50,918` bytes (> `32,768` bytes) → `alert_triggered = True`.
  - **Phục hồi A (Heartbeat):** Sau `resume_connector("logix_cod_slot")` và `emit_heartbeat("logix_cod_slot")`, `confirmed_flush_lsn` tiến lên LSN của bản ghi heartbeat mới nhất → `lag_after_heartbeat_bytes = 0`.
  - **Phục hồi B (Drop Slot dài hạn):** Sau `drop_replication_slot("logix_cod_slot")` và `reclaim_wal()`, không còn slot nào ghim WAL → `retained_wal_after_drop_bytes = 0`.

### M5 — Schema Evolution `BACKWARD` (`check_schema_evolution_backward`)

- **Lệnh kiểm tra:** `python lab/tools/test_lab.py lab/tests/autograder -k m5 -v` (2/2 passed; log tại [`pytest-core.txt`](../../lab/results/pytest-core.txt)).
- **Kết quả quan sát thực tế trên `logix.public.cod_shipments-value`:**
  - `v1_baseline`: `compatible=True`, `registered_version=1`, `breaking_fields=[]`.
  - `v2_additive_with_default` (thêm `cod_fee_vnd`, `required=False`, `default=0`): `compatible=True`, `registered_version=2`, `breaking_fields=[]`.
  - `v3_breaking_required_no_default` (thêm `customs_clearance_code`, `required=True`, không có `default`): `compatible=False`, `registered_version=None`, `breaking_fields=['customs_clearance_code']`, lý do: *"New required field 'customs_clearance_code' is missing a default value (breaks BACKWARD compatibility)."*
  - `v4_breaking_type_change` (đổi `cod_amount_vnd` từ `int` → `string`): `compatible=False`, `registered_version=None`, `breaking_fields=['cod_amount_vnd']`, lý do: *"Field 'cod_amount_vnd' changed type from 'int' to 'string' (breaks BACKWARD compatibility)."*

### Tham khảo Docker/dbt — Stretch S1 (tùy chọn, không cộng điểm)

Đã đọc và đối chiếu 3 file cấu hình tham khảo trong `docs/references/docker/` với engine của Lab 18 (không khởi chạy cụm Docker):
- **[`docker-compose.yml`](../../docs/references/docker/docker-compose.yml):** Dùng PostgreSQL 18 bật `wal_level=logical` và giới hạn `max_slot_wal_keep_size=2GB` (biện pháp bảo vệ đĩa ở production cho bài toán phình WAL ở M4), kết hợp Apache Kafka 4.3.0 chế độ **KRaft-only** (không còn ZooKeeper) và Debezium Connect 3.7.0.
- **[`debezium-postgres-connector.json`](../../docs/references/docker/debezium-postgres-connector.json):** Khai báo `plugin.name: "pgoutput"`, `tombstones.on.delete: "true"` (tương ứng M1), `heartbeat.action.query` ghi vào `public.debezium_heartbeat` (tương ứng M4), `signal.data.collection` hỗ trợ incremental snapshot (DBLog), và SMT `io.debezium.transforms.outbox.EventRouter` định tuyến `outbox_events` theo `aggregatetype` với key `aggregateid` sang `logix.outbox.event.${routedByValue}` (tương ứng M2).
- **[`dbt_fct_cod_settlement.sql`](../../docs/references/docker/dbt_fct_cod_settlement.sql):** Chọn `incremental_strategy='merge'` theo `unique_key='shipment_id'` để đảm bảo idempotency khi replay (tương ứng M3); chọn `on_schema_change='append_new_columns'` để tự động tiếp nhận các cột bổ sung an toàn theo chuẩn BACKWARD (tương ứng M5) mà không làm gãy pipeline; lọc `where op is not null` trước khi chạy `row_number() over (partition by shipment_id order by lsn desc, ts_ms desc)` nhằm loại bỏ các bản ghi Kafka tombstone (`value IS NULL`) để tránh làm nhiễu xếp hạng hoặc ghi đè giá trị NULL lên vận đơn hợp lệ.

---

## 4. Quyết định kỹ thuật

- **Quyết định chọn ngữ nghĩa Commit Offset sau xử lý (At-Least-Once) kết hợp Idempotent Merge Sink (M3):**
  - **Đầu vào / Đầu ra:** Nhận tập thông điệp chưa commit từ `broker.poll_ordered_by_lsn()`, áp dụng lần lượt lên `sink`, theo dõi `max_offset_by_partition`, và **chỉ gọi `broker.commit_offset(..., highest_offset + 1)` sau khi toàn bộ vòng lặp hoàn tất không lỗi** (tuyệt đối không đặt commit trong khối `finally`).
  - **Đánh đổi (Trade-off):**
    - Nếu commit offset *trước* khi ghi sink (At-Most-Once), crash giữa batch sẽ gây mất dữ liệu vĩnh viễn (không thể đối soát COD).
    - Chọn At-Least-Once chấp nhận chi phí phải xử lý lại các thông điệp trước điểm crash (duplicate delivery), và chuyển trách nhiệm chống trùng lặp sang phía sink bằng khóa chính + LSN monotonic guard + delete watermark.
  - **Khác biệt giữa mô phỏng và production:** Trong mô phỏng, `poll_ordered_by_lsn()` sắp xếp toàn cục theo `lsn` trước khi lặp; trong Kafka production, thứ tự chỉ được đảm bảo **trong phạm vi từng partition** (đó là lý do khóa `aggregateid` ở M2 mang tính sống còn), và consumer cần cơ chế xử lý rebalance/checkpoint phức tạp hơn nhiều.

---

## 5. Khó khăn và cách xử lý

- **Lỗi thực tế gặp phải:** Khi chạy `python lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q` trên Windows 11, 12 test sử dụng fixture `tmp_path` của `test_frozen.py` gặp `PermissionError: [WinError 5] Access is denied` khi pytest truy cập thư mục tạm cũ `C:\Users\vuxnye\AppData\Local\Temp\pytest-of-vuxnye`.
- **Cách tái hiện & xử lý:** Không sửa bất kỳ file test hay file khóa FROZEN nào. Đặt biến môi trường tạm `$env:TEMP` và `$env:TMP` sang thư mục sạch mới (`$env:LOCALAPPDATA\Temp\lab18_pytest_tmp`, nằm ngoài repo) rồi chạy lại đúng lệnh kiểm thử `test_lab.py`.
- **Kết quả sau xử lý:** Toàn bộ `18 passed in 2.58s` trong [`lab/results/pytest-edge.txt`](../../lab/results/pytest-edge.txt), và `python lab/tools/check_frozen.py` giữ nguyên `FROZEN OK: 17/17 protected files match.`

---

## 6. Tự đánh giá và sử dụng AI

### Tự đánh giá đối chiếu [`docs/RUBRIC.md`](../../docs/RUBRIC.md)

| Tiêu chí | Điểm tối đa | Tự đánh giá | Trạng thái & Bằng chứng |
|---|---:|---:|---|
| CP1 / M1 — Delete Visibility | 15 | 15/15 | Đạt 2/2 test M1; xác minh đầy đủ batch vs. CDC, delete & tombstone. |
| CP2 / M2 — Transactional Outbox | 20 | 20/20 | Đạt 3/3 test M2; kiểm chứng commit, rollback chống dual write và partition routing. |
| CP3 / M3 — Crash-and-Replay Proof | 35 | 35/35 | Đạt 2/2 autograder M3 + 5/5 edge cases; chứng minh đủ 4 lượt đối chứng & khớp SHA-256. |
| CP4 / M4 — Replication Slot Hygiene | 15 | 15/15 | Đạt 1/1 test M4; cảnh báo lag 50,918 bytes, phục hồi heartbeat = 0 và reclaim WAL = 0. |
| CP5 / M5 — Schema Evolution BACKWARD | 15 | 15/15 | Đạt 2/2 test M5; chấp nhận v1/v2, từ chối v3/v4 kèm tên trường và lý do. |
| **Tổng tự đánh giá** | **100** | **100/100** | Đạt điều kiện qua môn ($\ge 75$ và đạt đủ 2 tiêu chí M3); FROZEN 17/17 OK. |

### Ghi nhận sử dụng AI

- **Công cụ sử dụng:** Trợ lý AI (Antigravity / Gemini) hỗ trợ phân tích cấu trúc repo, rà soát yêu cầu từng TODO, gợi ý cài đặt các hàm trong `lab/src/template.py` và rà soát trình bày báo cáo.
- **Tự kiểm chứng:** Đã trực tiếp chạy `python lab/tools/check_frozen.py`, `python lab/src/template.py`, toàn bộ 33 test (`10` autograder + `18` edge/frozen + `5` content scope), kiểm tra số liệu thực tế (count, tổng tiền COD, SHA-256, lag bytes, breaking fields) từ đầu ra chương trình thật, không sửa tay log kiểm thử hay bất kỳ file khóa nào.

---

## 7. Tài liệu tham khảo

- Tài liệu hướng dẫn và đề bài trong repo: `README.md`, `docs/student_guide.md`, `docs/exercises.md`, `docs/RUBRIC.md`, `docs/RULES.md`, `docs/SUBMISSION.md`, `docs/references/docker/*`.
- PostgreSQL Documentation — *Logical Decoding Concepts*: https://www.postgresql.org/docs/current/logicaldecoding-explanation.html
- Debezium Documentation — *Outbox Event Router SMT*: https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html
