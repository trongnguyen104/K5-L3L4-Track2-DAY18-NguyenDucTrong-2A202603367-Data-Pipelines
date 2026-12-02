# Báo cáo cá nhân — Lab 18

Đổi tên thành MSSV_HoTen.md. Thay hướng dẫn bằng phần trình bày của bạn; không dùng AI viết thay báo cáo hoặc tạo kết quả.

## 1. Thông tin

- Họ và tên:
- MSSV:
- Lớp:
- Repo bài nộp:
- Commit được nộp:
- Python, hệ điều hành và phiên bản dependency thực tế:

## 2. Tóm tắt cách làm

Mô tả luồng CDC → outbox → sink, bốn lượt đối chứng crash/replay và các checkpoint đã hoàn thành của Lab 18. Nêu giới hạn mô phỏng SQLite/Kafka/WAL cục bộ.

Lab 18 tập trung kiểm tra các vấn đề thường gặp trong một luồng dữ liệu CDC và xử lý sự kiện. Em triển khai các checkpoint trong `lab/src/template.py`, sử dụng engine mô phỏng cục bộ tại `lab/src/pipeline_engine.py` và kiểm tra bằng bộ autograder trong `lab/tests/autograder`.

Luồng xử lý tổng quát:

1. **CDC (Change Data Capture):** đọc các thay đổi trên dữ liệu nguồn, bao gồm tạo mới, cập nhật và xóa. Với thao tác xóa, cần bảo toàn thông tin delete và tombstone để downstream có thể nhận biết bản ghi đã bị xóa.
2. **Transactional Outbox:** ghi dữ liệu nghiệp vụ và sự kiện outbox trong cùng một transaction. Khi transaction thành công, cả hai phần dữ liệu cùng được lưu; khi có lỗi giữa chừng, transaction rollback để tránh trạng thái chỉ ghi được một phía.
3. **Outbox Event Router:** lấy bản ghi outbox và chuyển thành thông điệp theo topic, key, payload và headers tương ứng.
4. **Sink:** consumer đọc thông điệp, áp dụng thay đổi vào bảng đích rồi mới commit offset. Cách sắp xếp này cho phép thông điệp được đọc lại nếu chương trình gặp sự cố trước khi commit offset.

Bốn lượt đối chứng crash/replay được xem xét trong phần kiểm chứng gồm các tình huống ghi sink và commit offset ở những thời điểm khác nhau, qua đó làm rõ sự khác biệt giữa xử lý at-least-once và tính idempotent của sink. Kết quả kiểm tra M3 của bài làm xác nhận Merge sau replay khớp dữ liệu golden; trong khi Append tăng số dòng khi phát lại bốn thông điệp.

**Giới hạn mô phỏng:** kết quả được tạo trong engine cục bộ của bài lab. SQLite/database, Kafka broker, replication slot và WAL ở đây là các thành phần mô phỏng phục vụ kiểm thử logic. Vì vậy, kết quả chứng minh hành vi theo mô hình và API của lab, không phải benchmark hay xác nhận vận hành trên PostgreSQL, Kafka hoặc hệ thống CDC production thực tế. Quy tắc schema cũng là quy tắc BACKWARD rút gọn của bài lab, không nên xem là thay thế đầy đủ cho mọi quy tắc của Avro hoặc Schema Registry thực tế.

## 3. Kết quả và bằng chứng

Mã nguồn triển khai chính: [`../../lab/src/template.py`](../../lab/src/template.py)

Engine mô phỏng: [`../../lab/src/pipeline_engine.py`](../../lab/src/pipeline_engine.py)

Thư mục lưu kết quả: [`../../lab/results`](../../lab/results)

### M1 — Delete Visibility

**Hành vi và kết quả**

M1 kiểm tra sự khác biệt giữa batch snapshot và CDC khi dữ liệu nguồn có bản ghi bị xóa hoặc chuyển trạng thái. Trong kết quả của bài lab, batch không còn hiển thị `LX-DEL-001` và `DELIVERY_FAILED`, vì batch thể hiện trạng thái dữ liệu tại thời điểm truy vấn chứ không lưu đầy đủ lịch sử thay đổi.

CDC giữ lại chuỗi sự kiện thay đổi, bao gồm sự kiện delete và tombstone. Nhờ đó, consumer có thể nhận biết bản ghi đã bị xóa thay vì hiểu nhầm rằng bản ghi chưa từng tồn tại. CDC cũng bảo toàn các trạng thái trung gian cần thiết để tái dựng quá trình thay đổi.

**Lệnh kiểm tra**

```powershell
python lab/tools/test_lab.py lab/tests/autograder -k m1 -q
```

**Kết quả xác nhận:** M1 nằm trong bộ kiểm thử tổng hợp đã chạy thành công; toàn bộ 10 test của M1–M5 đều PASS.

**Vấn đề và cách xử lý:** Ở lần kiểm tra ban đầu, một test M1 thất bại với `KeyError: 'value'`. Nguyên nhân là danh sách sự kiện delete chỉ lưu phần `value`, trong khi test cần truy cập cấu trúc event đầy đủ qua `del_evt["value"]["op"]`. Em sửa phần lưu sự kiện để append toàn bộ `event`, sau đó chạy lại autograder.

### M2 — Transactional Outbox

**Hành vi và kết quả**

M2 triển khai ghi order và outbox event trong cùng một transaction. Khi ghi thành công, cả hai bảng đều có một bản ghi tương ứng:

```text
SUCCESS: True
Orders: 1 Outbox: 1
```

Khi cố tình tạo lỗi sau bước insert order nhưng trước bước insert outbox, transaction rollback. Kết quả quan sát được:

```text
ERROR: Simulated failure after order insert
Orders: 0 Outbox: 0
```

Kết quả này cho thấy không xuất hiện trạng thái ghi order thành công nhưng thiếu outbox event trong tình huống lỗi được mô phỏng.

Phần routing tạo topic theo `topic_prefix` và `aggregatetype`, sử dụng `aggregateid` làm key, chuyển payload về dữ liệu JSON phù hợp và đính kèm headers `event_id`, `event_type`. Việc dùng aggregate ID làm key giúp các sự kiện cùng aggregate có cùng khóa định tuyến theo mô hình broker của lab.

**Lệnh kiểm tra**

```powershell
python lab/tools/test_lab.py lab/tests/autograder -k m2 -q
```

**Kết quả xác nhận:**

```text
3 passed, 7 deselected in 0.09s
```

### M3 — Crash-and-Replay Proof

**Hành vi và kết quả**

M3 kiểm tra tình huống consumer đã ghi dữ liệu xuống sink nhưng gặp sự cố trước khi commit Kafka offset. Khi khởi động lại, consumer có thể đọc lại các thông điệp đó. Đây là hành vi at-least-once; để tránh dữ liệu trùng, sink cần có cơ chế idempotent phù hợp.

Với chiến lược **Merge**, consumer áp dụng upsert cho các thao tác tạo mới/cập nhật và delete cho thao tác xóa. Sau replay, kết quả khớp dữ liệu golden:

- Số dòng: **5**
- Tổng COD: **2.650.000 VND**
- SHA-256 checksum: **trùng với checksum golden**

Với chiến lược **Append**, dữ liệu được ghi nối. Khi replay bốn thông điệp đã được ghi trước đó, số dòng tăng từ **12 lên 16**, thể hiện bốn bản ghi trùng được thêm vào. Kết quả này minh họa vì sao Append không tự bảo đảm idempotency khi consumer có thể phát lại thông điệp.

**Lệnh kiểm tra**

```powershell
python lab/tools/test_lab.py lab/tests/autograder -k m3 -q
```

**Kết quả xác nhận:**

```text
2 passed, 8 deselected in 0.09s
```

### M4 — Replication Slot Hygiene

**Hành vi và kết quả**

M4 mô phỏng trường hợp connector bị pause trong khi database nguồn tiếp tục phát sinh thay đổi. Replication slot chưa được xác nhận tiến độ sẽ giữ lại WAL cần thiết cho việc tiếp tục CDC, khiến lượng WAL bị giữ lại tăng lên.

Kết quả chạy drill đã ghi nhận:

```text
{
  'lag_while_paused_bytes': 50918,
  'alert_triggered': True,
  'lag_after_heartbeat_bytes': 0,
  'retained_wal_after_drop_bytes': 0
}
```

Lag khi connector tạm dừng là **50.918 byte**, lớn hơn ngưỡng cảnh báo **32.768 byte**, nên cảnh báo được kích hoạt. Sau khi resume và phát heartbeat, lag giảm về **0**. Sau khi drop replication slot và reclaim WAL, lượng retained WAL cũng về **0**.

Kết quả minh họa hai thao tác có mục đích khác nhau: heartbeat giúp cập nhật tiến độ xác nhận của connector; drop slot loại bỏ cơ chế giữ WAL của slot khi slot không còn cần thiết. Trong production, chỉ được drop slot sau khi xác nhận không còn cần tiếp tục CDC từ slot đó.

**Lệnh kiểm tra**

```powershell
python lab/tools/test_lab.py lab/tests/autograder -k m4 -q
```

**Kết quả xác nhận:**

```text
1 passed, 9 deselected in 0.07s
```

### M5 — Schema Evolution BACKWARD

**Hành vi và kết quả**

M5 kiểm tra khả năng đăng ký schema mới theo quy tắc BACKWARD rút gọn của engine. Kết quả:

- **v1:** được chấp nhận và đăng ký ở version 1.
- **v2:** được chấp nhận vì bổ sung trường có giá trị mặc định; đăng ký ở version 2.
- **v3:** bị từ chối vì bổ sung trường required nhưng không có default.
- **v4:** bị từ chối vì thay đổi kiểu dữ liệu của trường đã tồn tại.

Khi schema không tương thích, hàm trả về trạng thái không tương thích, nêu trường gây lỗi và lý do cụ thể, đồng thời không đăng ký schema mới. Vì vậy, registry vẫn giữ hai version hợp lệ sau các lần kiểm tra.

**Lệnh kiểm tra**

```powershell
python lab/tools/test_lab.py lab/tests/autograder -k m5 -q
```

**Kết quả xác nhận:**

```text
1 passed, 9 deselected in 0.07s
```

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Nếu đọc phần tham khảo, giải thích publication, replication slot, Outbox Event Router và dbt đối chiếu với engine của Lab 18. Không cần nộp log pytest stretch; nếu bỏ qua, ghi rõ.

## 4. Quyết định kỹ thuật

**Quyết định: chỉ commit offset sau khi sink đã ghi xong batch.**

Đầu vào của consumer là batch thông điệp đã đọc từ topic cùng offset tương ứng. Consumer áp dụng từng thay đổi vào sink; chỉ sau khi thao tác ghi sink hoàn tất mới commit offset tiếp theo. Nếu tiến trình gặp sự cố sau khi ghi sink nhưng trước khi commit offset, thông điệp có thể được đọc lại.

Đánh đổi của quyết định này là hệ thống ưu tiên không bỏ sót thông điệp theo mô hình at-least-once, nhưng có thể phát lại thông điệp. Vì vậy, sink Merge cần xử lý idempotent, chẳng hạn upsert theo khóa định danh và áp dụng delete tương ứng. Sink Append đơn thuần không có cơ chế chống trùng nên kết quả có thể tăng số dòng sau replay, như đối chứng M3 đã thể hiện.

Trong production, việc commit offset, transaction của sink, khả năng idempotent, quản lý schema và giám sát consumer cần được thiết kế theo công nghệ triển khai thực tế. Bài lab chỉ mô phỏng thứ tự thao tác và hậu quả crash/replay; không chứng minh tính nguyên tử xuyên suốt giữa Kafka và một database production.


## 5. Khó khăn và cách xử lý

| Khó khăn thực tế | Nguyên nhân | Cách xử lý và kiểm tra lại |
|---|---|---|
| M1 thất bại với `KeyError: 'value'` ở lần chạy đầu | Sự kiện delete được lưu thiếu cấu trúc event mà test cần truy cập | Sửa để append toàn bộ `event`, sau đó chạy lại M1 và bộ autograder tổng hợp |
| Chạy kiểm tra trực tiếp gặp `ModuleNotFoundError: No module named 'pipeline_engine'` | Python không tìm thấy module engine theo cách import/đường dẫn đang dùng | Chạy bằng script autograder từ thư mục repo theo cấu trúc của lab; khi cần import trực tiếp, thiết lập `PYTHONPATH` phù hợp |
| Cần kiểm chứng rollback của Outbox | Có thể xảy ra trạng thái chỉ ghi order mà không ghi outbox nếu không có transaction chung | Tạo lỗi có chủ đích sau insert order; kiểm tra kết quả cả `Orders` và `Outbox` đều bằng 0 |
| Cần kiểm chứng crash/replay | Consumer có thể ghi sink xong nhưng chưa commit offset | Đối chiếu Merge với golden checksum và Append trước/sau replay |
| Cần kiểm chứng WAL được giữ lại khi connector dừng | Slot chưa xác nhận tiến độ có thể làm WAL lag tăng | Pause connector, tạo noise events, đo lag; sau đó resume/heartbeat, drop slot và đo lại |

Sau khi hoàn thành các sửa đổi, em chạy lại toàn bộ autograder:

```powershell
python lab/tools/test_lab.py lab/tests/autograder/ -v
```

Kết quả cuối cùng:

```text
10 passed in 0.22s
```

## 6. Tự đánh giá và sử dụng AI

Tổng hợp, bộ autograder cốt lõi có **10/10 test PASS**. Đây là bằng chứng các hành vi được kiểm tra trong engine mô phỏng đáp ứng test của lab. Kết quả này không tự động đồng nghĩa với điểm tuyệt đối; việc chấm cuối cùng còn phụ thuộc vào rubric, chất lượng code, log thực tế, commit và khả năng giải thích khi được hỏi.

### Sử dụng AI

Em sử dụng công cụ AI hội thoại để:

- Hỗ trợ phân tích yêu cầu từng checkpoint và diễn giải các khái niệm CDC, outbox, crash/replay, replication slot và schema evolution.
- Hỗ trợ rà soát lỗi khi test thất bại, xác định vị trí cần kiểm tra và đề xuất hướng sửa.
- Hỗ trợ diễn đạt phần giải thích kỹ thuật và cấu trúc báo cáo.

AI được sử dụng như công cụ hỗ trợ, không thay thế bước kiểm chứng.

## 7. Tài liệu tham khảo

Liệt kê nguồn và phần tham khảo, hoặc ghi không dùng nguồn ngoài.
