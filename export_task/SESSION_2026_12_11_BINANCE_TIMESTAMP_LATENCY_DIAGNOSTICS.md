# SESSION EXPORT — Binance Timestamp Drift & Stage Timing Diagnostics
**Date:** 2026-12-11
**Scope:** Binance WebSocket ingestion, Kafka trade/DLQ publishing, incident diagnosis

---

## 1. MỤC TIÊU

Điều tra vì sao Binance trade bị ST14 quarantine với `timestamp_clock_drift`, phân biệt độ trễ do clock, upstream/network, xử lý WebSocket, hay Kafka; bổ sung timing logs để lần chạy tiếp theo xác định stage chậm.

## 2. KẾT QUẢ ĐIỀU TRA

### DLQ và timestamp

- Topic `trading.contract_violations.dlq` có một partition; tại thời điểm kiểm tra offset cuối là `55064`.
- Mười record cũ nhất được đọc có `E`/`T` chỉ cũ hơn `received_at_ms` trong payload DLQ khoảng 5–7 giây. Trường `received_at_ms` của payload là thời điểm tạo payload quarantine, không phải WebSocket receive time.
- Mười record ở offset `55054–55063` có `E`/`T` cũ hơn thời điểm DLQ khoảng 163.7–163.8 giây. `E` và `T` khác nhau tối đa khoảng 1 ms.
- Log runtime ngày 2026-12-11 cho thấy các trade BTC cũ khoảng 42.756–42.916 giây tại thời điểm ứng dụng đọc/validate; ngưỡng runtime là 10 giây. `ingestion_minus_received_ms` chỉ khoảng 2–5 ms.
- Các lần ghi DLQ được log trong khoảng 20–41 ms. Điều này cho thấy validator không mất hàng chục giây; trade đã cũ trước hoặc tại lúc ứng dụng đọc được nó. Ghi DLQ đồng bộ có thể làm giảm tốc độ đọc nếu message đến nhanh hơn khả năng xử lý, nhưng log hiện có chưa chứng minh đó là nguyên nhân ban đầu của toàn bộ độ trễ.

### Clock và container

- Host báo NTP synchronized; offset đo được khoảng -537 ms.
- So sánh Binance API với host cho kết quả khoảng -70 đến +349 ms trong các mẫu đã thu, với thời gian request 492–1640 ms. Sai khác này không giải thích độ trễ hàng chục giây tại thời điểm đo.
- Producer container chạy từ `2026-12-11T03:24:25Z` đến `2026-12-11T04:00:49Z`; trạng thái cuối `exit=0`, `oom=false`, restart policy `unless-stopped`. Đây không phải bằng chứng OOM/crash; cần log cuối hoặc Docker events để xác nhận tín hiệu dừng.
- Compose không chạy được do thiếu `AWS_ACCESS_KEY_ID`; lỗi cấu hình Compose không tự chứng minh đây là nguyên nhân container đã dừng.
- `docker stats` trước đó cho thấy producer CPU thấp trong một mẫu, trong khi Kafka brokers dùng RAM cao (broker 3 gần 96%). Đây là dấu hiệu cần theo dõi, không phải kết luận nghẽn vì mẫu không đồng thời với log sự cố.

## 3. THAY ĐỔI ĐÃ THỰC HIỆN

- `dataops_stream_producer/pkg/sources/binance/websocket/producer.go`
  - Đo thời gian chờ `ReadMessage()`.
  - Mở rộng log drift với `websocket_read_wait_ms`, `read_to_validate_ms`, `validate_duration_ms`.
  - Mở rộng log quarantine với `read_to_dlq_start_ms`, `publish_duration_ms`, `read_to_dlq_complete_ms`.
  - Khi bật diagnostic, log tuổi event tại lúc đọc và thời gian từ read đến khi bắt đầu/kết thúc publish trade hợp lệ.
- `dataops_stream_producer/pkg/producer/producer.go`
  - Khi diagnostic bật, log riêng thời gian serialize, send path và tổng thời gian của `PublishTrade`.
  - Với contract DLQ, log riêng thời gian JSON marshal, gọi Kafka `SendMessage`, và tổng thời gian.
- `infra_dataops_finance_trading/docker-compose.yml`
  - Có biến `TRADE_TIMING_LOGS`, mặc định `false`, để chỉ bật log chi tiết trong đợt chẩn đoán ngắn.

Diagnostic log được điều khiển bằng `TRADE_TIMING_LOGS=true` lúc tiến trình khởi động. `websocket_read_wait_ms` chỉ đo thời gian gọi `ReadMessage()` chờ frame trả về, không phải phép đo trực tiếp độ trễ một chiều của mạng. `send_path_ms` bao gồm đường gọi resilience; nếu có log `[Resilience] ... buffered`, message có thể đã được buffer thay vì broker xác nhận ghi ngay.

## 4. CÁCH CHẠY ĐỢT CHẨN ĐOÁN

Trước hết, cấu hình `AWS_ACCESS_KEY_ID` hợp lệ trong `../.env` mà không chia sẻ credential. Từ `infra_dataops_finance_trading/`:

```bash
TRADE_TIMING_LOGS=true docker compose --env-file ../.env \
  up -d --build --no-deps dataops-stream-producer

docker logs -f --since 30s dataops-stream-producer 2>&1 \
  | grep -E '\[TradeTiming\]|timestamp_clock_drift'
```

Chỉ thu log khoảng 30–60 giây để tránh log volume cao làm tăng tải. `Ctrl+C` dừng theo dõi, không dừng container. Tắt diagnostic bằng cách recreate service không đặt `TRADE_TIMING_LOGS=true`:

```bash
docker compose --env-file ../.env \
  up -d --no-deps dataops-stream-producer
```

## 5. CÁCH ĐỌC LOG MỚI

- `event_age_at_read_ms` cao, nhưng `read_to_validate_ms` và Kafka send nhanh: message đã cũ khi ứng dụng đọc; kiểm tra upstream/network hoặc backlog tích tụ trước đó.
- `kafka_send_ms`/`send_path_ms` cao: kiểm tra Kafka broker, replica ACK, network nội bộ và resource pressure.
- `serialize_ms` cao: xem CPU/serialization.
- `read_to_dlq_complete_ms` cao nhưng `kafka_send_ms` thấp: chậm ở phần xử lý/chuẩn bị payload trước hoặc sau send.
- So sánh thời gian và số lượng `trade_id` liên tiếp để xem tốc độ xử lý; consumer lag chỉ đo consumer downstream, không đo backlog WebSocket.

## 6. KIỂM THỬ VÀ TRẠNG THÁI

- Đã chạy `gofmt` trên hai file Go có thay đổi.
- `go test ./pkg/producer ./pkg/sources/binance/websocket` thành công.
- `git diff --check` thành công.
- Chưa khởi động lại producer trong phiên này vì Compose yêu cầu `AWS_ACCESS_KEY_ID` chưa được cấu hình trong môi trường lệnh.
- Thay đổi có sẵn của người dùng trong `dataops_stream_producer/config/data_contracts.yaml` được giữ nguyên; không đưa giá trị/credential nhạy cảm vào bản export này.
