# DataOps Operations Runbook

Tài liệu vận hành tập trung cho Kafka, Spark processing, lakehouse maintenance và xác thực TCBS. Các thao tác có khả năng dừng dịch vụ, ghi/xóa dữ liệu hoặc gọi API bên ngoài chỉ được chạy ở local/dev/staging đã được phê duyệt; không chạy chaos test trong production.

## Nguyên tắc an toàn

- Xác nhận đúng Docker context, compose project và môi trường trước mọi thao tác.
- Dùng service key trong Compose (`kafka1`, `minio`, `dataops-processing`...), không nhầm với `container_name` (`dataops-kafka1`, `dataops-minio`...).
- Không chạy `docker compose down -v`, xóa Kafka/MinIO volumes, xóa Spark checkpoint hoặc chạy VACUUM retention thấp để xử lý sự cố.
- Không ghi API key, JWT, Smart OTP, password hay token vào tài liệu, shell history, log hoặc ticket. Lấy secrets từ secret manager hoặc `.env` cục bộ được bảo vệ.
- Sao lưu/đánh giá khả năng phục hồi dữ liệu trước các thao tác bảo trì có tính phá hủy.

## Compose quick reference

Chạy từ repository root:

```bash
COMPOSE_FILE=infra_dataops_finance_trading/docker-compose.yml

docker compose -f "$COMPOSE_FILE" ps
docker compose -f "$COMPOSE_FILE" config --services
docker compose -f "$COMPOSE_FILE" logs --tail=200 <service>
```

Compose service keys hiện hành gồm `kafka1`, `kafka2`, `kafka3`, `minio`, `minio-init`, `redis`, `influxdb`, `spark-master`, `spark-worker`, `dataops-stream-producer`, `dataops-backend-api`, `dataops-batch-api` và `dataops-processing`. Host API port của backend là `8080`; MinIO API là `9010`, console `9011`.

## Kafka broker incident

### Triage

1. Xác nhận broker và dependencies:

```bash
docker compose -f "$COMPOSE_FILE" ps kafka1 kafka2 kafka3
docker compose -f "$COMPOSE_FILE" logs --tail=200 kafka1 kafka2 kafka3
```

2. Kiểm tra broker còn lại có phản hồi và partition dưới min ISR:

```bash
docker compose -f "$COMPOSE_FILE" exec -T kafka2 \
  kafka-broker-api-versions --bootstrap-server kafka2:29092

docker compose -f "$COMPOSE_FILE" exec -T kafka2 \
  kafka-topics --bootstrap-server kafka2:29092 \
  --describe --under-min-isr-partitions
```

3. Kiểm tra consumer lag nếu Kafka còn truy cập được:

```bash
docker compose -f "$COMPOSE_FILE" exec -T kafka2 \
  kafka-consumer-groups --bootstrap-server kafka2:29092 \
  --describe --group spark-streaming-group
```

### Khôi phục

- Nếu một broker dừng, xem log và tình trạng disk trước khi chỉ khởi động lại broker đó:

```bash
docker compose -f "$COMPOSE_FILE" start kafka1
docker compose -f "$COMPOSE_FILE" ps kafka1
docker compose -f "$COMPOSE_FILE" logs --tail=200 kafka1
```

- Chỉ dùng `restart kafka1` khi đã xác định nguyên nhân và start không khôi phục được. Không restart cả cụm như bước đầu tiên.
- Xác nhận broker khỏe, ISR đã phục hồi và lag giảm trước khi đóng incident.
- Nếu có `NotEnoughReplicas`, không hạ `min.insync.replicas` để ép ghi. Escalate theo chính sách khôi phục dữ liệu và tính nhất quán.

### Chaos drills (chỉ local/dev/staging)

Các script có sẵn: `scripts/chaos/kill_kafka_broker.sh`, `partition_network.sh`, `oom_spark_executor.sh` và `chaos_test.sh`. Chúng dừng broker, ngắt Docker network hoặc thay đổi memory limit của container. Chỉ chạy khi đã thông báo, xác nhận đúng compose project và có người theo dõi:

```bash
for script in scripts/chaos/*.sh; do bash -n "$script"; done
bash scripts/chaos/kill_kafka_broker.sh kafka1
bash scripts/chaos/partition_network.sh kafka1
bash scripts/chaos/oom_spark_executor.sh dataops-processing
bash scripts/chaos/chaos_test.sh
```

Các script có cleanup trap nhưng không thay thế kiểm tra thủ công. `chaos_test.sh` đo khả năng broker còn lại phản hồi và gửi một message thử; kết quả không tự chứng minh end-to-end không mất/nhân đôi dữ liệu. Lưu lại thời gian failover, offsets, consumer lag và kết quả khôi phục. SLA dưới 30 giây trong plan là tiêu chí cần đo, không phải bảo đảm mặc định.

## Spark processing recovery

1. Kiểm tra trạng thái container, log, Kafka và MinIO trước khi restart:

```bash
docker compose -f "$COMPOSE_FILE" ps dataops-processing kafka1 kafka2 kafka3 minio
docker compose -f "$COMPOSE_FILE" logs --tail=200 dataops-processing
```

2. Giữ nguyên checkpoint location khi restart cùng một streaming query. Không xóa hoặc đổi checkpoint để “làm sạch” lỗi; việc đó có thể làm query khởi động lại từ offset/state khác và tạo replay hoặc duplicate.
3. Nếu xác định container processing bị dừng, restart riêng service sau khi dependencies khỏe:

```bash
docker compose -f "$COMPOSE_FILE" restart dataops-processing
docker compose -f "$COMPOSE_FILE" logs --tail=200 dataops-processing
```

4. Theo dõi consumer lag, batch progress và sink trước khi xác nhận phục hồi.

**Giới hạn hiện tại:** Compose đặt `SPARK_CHECKPOINT_DIR` dưới `/tmp/spark-checkpoints/vwap_job`. `/tmp` trong container không phải storage bền vững qua việc thay thế/recreate container. Vì vậy không được coi cấu hình hiện tại là checkpoint recovery production-grade; trước khi chứng nhận recovery, cần chuyển checkpoint sang storage bền vững dùng chung, kiểm tra quyền truy cập và kiểm thử restart thực tế. Plan đề xuất S3/MinIO, nhưng bucket/path phải khớp cấu hình storage đang dùng.

## Lakehouse maintenance

Module hiện nằm tại `dataops_processing/jobs/maintainance/lakehouse_compaction.py` (chính tả `maintainance`). Chạy từ repository root trong Python environment của processing:

```bash
python -m dataops_processing.jobs.maintainance.lakehouse_compaction --all --dry-run
python -m dataops_processing.jobs.maintainance.lakehouse_compaction --table vwap_1m --dry-run
```

Sau khi xác nhận bảng, cấu hình, backup/retention và maintenance window, chạy OPTIMIZE cho bảng được cấu hình:

```bash
python -m dataops_processing.jobs.maintainance.lakehouse_compaction --all
```

VACUUM là explicit opt-in vì xóa file vật lý. Chỉ chạy sau khi xác nhận không còn reader/job cần snapshot cũ và retention tối thiểu là 168 giờ:

```bash
python -m dataops_processing.jobs.maintainance.lakehouse_compaction --all --vacuum
```

Không dùng retention thấp hơn 168 giờ và không bỏ qua Delta retention safety check. CLI chỉ thao tác với các bảng khai báo trong `processing_config.yaml`.

**Known mismatch cần xử lý:** tài liệu test hiện tại import `dataops_processing.jobs.maintenance.lakehouse_compaction`, nhưng source nằm trong package `maintainance`. Đồng bộ import/test path trước khi dựa vào bài test compaction làm bằng chứng release.

## TCBS token operations

- TCBS dùng API key và Smart OTP để cấp JWT; token có thời hạn theo cấu hình/tài liệu TCBS (hiện tài liệu dự án ghi khoảng 8 giờ). Smart OTP dùng một lần và hết hạn nhanh.
- Endpoint cấp token được tài liệu dự án ghi là `POST https://openapi.tcbs.com.vn/gaia/v1/oauth2/openapi/token`. Lấy token theo quy trình iFlash được tổ chức phê duyệt. Không đưa API key/OTP trực tiếp vào lệnh shell, source control, log hoặc chat; không in JWT ra log.
- Lưu token trong secret manager hoặc `.env` cục bộ có quyền hạn phù hợp, không commit `.env`. Chỉ dùng token thật trên môi trường được phép.
- Sau khi rotate token, recreate đúng consumer cần token theo quy trình triển khai hiện hành; xác nhận log không còn báo thiếu/hết hạn token mà không in token ra.
- Nếu OTP hết hạn/đã dùng, tạo OTP mới. Với HTTP 429, dừng retry liên tục và tuân thủ `Retry-After`/quy trình upstream.

## Liên quan

- [ADR-001: Kafka KRaft Production Hardening](adr/ADR-001-kafka-kraft-production.md)
- [Production hardening plan](PLAN_REPO03_Trading_production.md)
- [Test book](test_book.md)
