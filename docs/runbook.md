# DataOps Operations Runbook

Tài liệu vận hành tập trung cho Kafka, Spark processing, lakehouse maintenance và xác thực TCBS. Các thao tác có khả năng dừng dịch vụ, ghi/xóa dữ liệu hoặc gọi API bên ngoài chỉ được chạy ở local/dev/staging đã được phê duyệt; không chạy chaos test trong production.

## Nguyên tắc an toàn

- Xác nhận đúng Docker context, compose project và môi trường trước mọi thao tác.
- Dùng service key trong Compose (`kafka1`, `rustfs`, `dataops-processing`...), không nhầm với `container_name` (`dataops-kafka1`, `rustfs-dataops-trading`...).
- Không chạy `docker compose down -v`, xóa Kafka/RustFS volumes, xóa Spark checkpoint hoặc chạy VACUUM retention thấp để xử lý sự cố.
- Không ghi API key, JWT, Smart OTP, password hay token vào tài liệu, shell history, log hoặc ticket. Lấy secrets từ secret manager hoặc `.env` cục bộ được bảo vệ.
- Sao lưu/đánh giá khả năng phục hồi dữ liệu trước các thao tác bảo trì có tính phá hủy.

## Compose quick reference

Chạy từ repository root:

```bash
COMPOSE_FILE=infra_dataops_finance_trading/docker-compose.yml
ENV_FILE=.env

docker compose --env-file "$ENV_FILE" -f "$COMPOSE_FILE" ps
docker compose --env-file "$ENV_FILE" -f "$COMPOSE_FILE" config --services
docker compose --env-file "$ENV_FILE" -f "$COMPOSE_FILE" logs --tail=200 <service>
```

Compose service keys hiện hành gồm `kafka1`, `kafka2`, `kafka3`, `rustfs`, `rustfs-init`, `redis`, `influxdb`, `spark-master`, `spark-worker`, `dataops-stream-producer`, `dataops-backend-api`, `dataops-batch-api` và `dataops-processing`. Host API port của backend là `8080`; RustFS API là `9003`, console `9004`.

## Pipeline dữ liệu / smoke-test WARN

Các dòng `WARN` Kafka topic hoặc InfluxDB VWAP không được bỏ qua trước khi xác nhận đường dữ liệu. Với warning topic Binance, khác với TCBS, phải phân biệt “ngoài giờ giao dịch TCBS” và lỗi thật.

### 1. Gate Kafka trước

Chạy từ repository root và đợi Kafka đủ thời gian khởi động/recovery:

```bash
COMPOSE_FILE=infra_dataops_finance_trading/docker-compose.yml
ENV_FILE=.env

docker compose --env-file "$ENV_FILE" -f "$COMPOSE_FILE" ps kafka1 kafka2 kafka3
docker compose --env-file "$ENV_FILE" -f "$COMPOSE_FILE" exec -T kafka1 \
  kafka-broker-api-versions --bootstrap-server kafka1:29092
docker compose --env-file "$ENV_FILE" -f "$COMPOSE_FILE" exec -T kafka1 \
  kafka-topics --bootstrap-server kafka1:29092 --list
```

Nếu lệnh trên timeout hoặc trả lỗi, đừng dùng offset 0 làm bằng chứng topic rỗng. Kiểm tra health/log:

```bash
docker inspect --format 'kafka1={{.State.Health.Status}}' dataops-kafka1
docker inspect --format 'kafka2={{.State.Health.Status}}' dataops-kafka2
docker inspect --format 'kafka3={{.State.Health.Status}}' dataops-kafka3

docker compose --env-file "$ENV_FILE" -f "$COMPOSE_FILE" logs --tail=300 kafka1 kafka2 kafka3
docker compose --env-file "$ENV_FILE" -f "$COMPOSE_FILE" exec -T kafka1 \
  kafka-topics --bootstrap-server kafka1:29092 \
  --describe --under-min-isr-partitions
```

Tìm `NotEnoughReplicas`, `OutOfSync`, lỗi controller/quorum hoặc broker không tham gia cụm. Không hạ `min.insync.replicas` để “ép” ghi; trước tiên phục hồi đủ broker/ISR. Sau khi cụm phản hồi, mô tả các topic:

```bash
docker compose --env-file "$ENV_FILE" -f "$COMPOSE_FILE" exec -T kafka1 \
  kafka-topics --bootstrap-server kafka1:29092 \
  --describe --topic binance.trade.ticks

docker compose --env-file "$ENV_FILE" -f "$COMPOSE_FILE" exec -T kafka1 \
  kafka-topics --bootstrap-server kafka1:29092 \
  --describe --topic tcbs.market.snapshot
```

Xác nhận leader và ISR phù hợp chính sách replication/min ISR.

### 2. Kiểm tra dữ liệu live Binance và TCBS

Kiểm tra producer:

```bash
docker compose --env-file "$ENV_FILE" -f "$COMPOSE_FILE" ps dataops-stream-producer
docker compose --env-file "$ENV_FILE" -f "$COMPOSE_FILE" logs --tail=500 dataops-stream-producer
```

Tìm lỗi DNS/firewall/Binance WebSocket, Kafka ack, serialization/schema hoặc credentials TCBS. Khi Kafka khỏe, consume dữ liệu mới từ topic:

```bash
docker compose --env-file "$ENV_FILE" -f "$COMPOSE_FILE" exec -T kafka1 \
  kafka-console-consumer --bootstrap-server kafka1:29092 \
  --topic binance.trade.ticks --timeout-ms 15000

docker compose --env-file "$ENV_FILE" -f "$COMPOSE_FILE" exec -T kafka1 \
  kafka-console-consumer --bootstrap-server kafka1:29092 \
  --topic tcbs.market.snapshot --timeout-ms 15000
```

Acceptance live:

- `binance.trade.ticks`: phải có record tăng trong sampling window trừ khi Binance/region đang bảo trì hoặc cổng upstream bị chặn.
- `tcbs.market.snapshot`: trong giờ HOSE ngày giao dịch mới mong đợi record; ngoài giờ, nghỉ lễ, upstream bảo trì hoặc thiếu credentials thì phải coi là scheduled skip và ghi lý do, không tự động thành production failure.
- Offset 0 hoặc không nhận message còn cần được xác nhận bằng producer log và upstream health, không suy ra topic rỗng chỉ từ một timeout.

### 3. Kiểm tra VWAP/Spark sink

Kiểm tra Spark và dependencies:

```bash
docker compose --env-file "$ENV_FILE" -f "$COMPOSE_FILE" ps \
  dataops-processing influxdb rustfs spark-master spark-worker
docker compose --env-file "$ENV_FILE" -f "$COMPOSE_FILE" logs --tail=800 dataops-processing
```

Tìm `VWAP ST12 stream started`, `batch_id`, `wrote`, Kafka/Spark schema error, lỗi InfluxDB hoặc lỗi RustFS/S3. Spark UI mặc định của Compose là host `8095`; mở `http://localhost:8095` và xác nhận master/worker/application/streaming query.

Thực hiện consume topic theo [bước 2](#2-kiểm-tra-dữ-liệu-live-binance-và-tcbs) trước. Sau đó chờ ít nhất một cửa sổ VWAP theo cấu hình (hiện `5 minutes`, trigger `30 seconds`) cộng watermark và startup delay. Kiểm tra InfluxDB bằng giá trị thật trong `.env` thay vì dùng secret mặc định:

```bash
curl -sS -X POST \
  'http://localhost:8086/api/v2/query?org=<INFLUXDB_ORG>' \
  -H 'Authorization: Token <INFLUXDB_TOKEN>' \
  -H 'Content-Type: application/vnd.flux' \
  --data-binary 'from(bucket:"<INFLUXDB_BUCKET>") |> range(start:-6h) |> filter(fn:(r)=>r._measurement=="vwap")' \
  | head -100
```

Không thay placeholder bằng token trong source/log/ticket. Nếu processing đã ghi nhưng smoke không thấy point, đối chiếu raw Flux response với parsing của `smoke_test.sh`; script grep CSV có thể nhạy cảm với header/output format.

Nếu cần loại trừ upstream, test bằng fixture/synthetic message với đúng schema contract của producer rồi publish qua một Kafka producer tool đã được phê duyệt trong dev/staging. Không gửi JSON tự bịa nếu topic dùng protobuf/Schema Registry. Xác nhận:

1. synthetic record được consume;
2. processing không lọc/schema reject;
3. InfluxDB xuất measurement `vwap`;
4. Delta Silver `_delta_log` có commit mới;
5. Spark không lặp/duplicate sai sau restart.

### 4. Smoke test và production gate

Chạy smoke thường sau khi infrastructure/market/live data đã ổn:

```bash
bash scripts/smoke_test.sh
```

Chỉ dùng strict gate khi có dữ liệu live hoặc fixture được chấp thuận:

```bash
SMOKE_STRICT=1 bash scripts/smoke_test.sh
```

Trong release:

- Kafka 1/2/3: `healthy` và controller quorum/ISR đạt yêu cầu.
- `binance.trade.ticks`: có message tăng theo sampling window hoặc có maintenance incident được ghi nhận.
- `tcbs.market.snapshot`: có dữ liệu trong giờ giao dịch/replay, hoặc explicit scheduled skip ngoài giờ/ngày nghỉ.
- Producer không crash-loop, không có ack/schema error mới.
- VWAP processing có batch progress và sink point/Delta commit theo dữ liệu test.
- Không dùng `running` hoặc smoke infrastructure pass làm bằng chứng duy nhất cho pipeline dữ liệu.

### Production deployment checklist

Không coi Docker Compose local là production-grade. Trước production, ít nhất cần secrets secret-manager/TLS; backup/restore và persistent checkpoint; resource monitoring; log rotation; alerting; immutable image/tag; rollback; và giới hạn port public.

```bash
docker compose --env-file .env.production -f "$COMPOSE_FILE" config
docker compose --env-file .env.production -f "$COMPOSE_FILE" pull
docker compose --env-file .env.production -f "$COMPOSE_FILE" up -d --build --wait

docker compose --env-file .env.production -f "$COMPOSE_FILE" ps
bash scripts/smoke_test.sh
```

Không chạy `down -v` trên production. Sau deployment, deploy dependencies trước app, chờ health gate, kiểm tra topic/ISR, chạy live hoặc fixture test, rồi mới chạy strict smoke. Giữ dữ liệu offsets, lag, log và thời gian recovery để làm bằng chứng release/rollback.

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
docker compose --env-file "$ENV_FILE" -f "$COMPOSE_FILE" ps dataops-processing kafka1 kafka2 kafka3 rustfs
docker compose --env-file "$ENV_FILE" -f "$COMPOSE_FILE" logs --tail=200 dataops-processing
```

2. Giữ nguyên checkpoint location khi restart cùng một streaming query. Không xóa hoặc đổi checkpoint để “làm sạch” lỗi; việc đó có thể làm query khởi động lại từ offset/state khác và tạo replay hoặc duplicate.
3. Nếu xác định container processing bị dừng, restart riêng service sau khi dependencies khỏe:

```bash
docker compose -f "$COMPOSE_FILE" restart dataops-processing
docker compose -f "$COMPOSE_FILE" logs --tail=200 dataops-processing
```

4. Theo dõi consumer lag, batch progress và sink trước khi xác nhận phục hồi.

**Giới hạn hiện tại:** Compose đặt `SPARK_CHECKPOINT_DIR` dưới `/tmp/spark-checkpoints/vwap_job`. `/tmp` trong container không phải storage bền vững qua việc thay thế/recreate container. Vì vậy không được coi cấu hình hiện tại là checkpoint recovery production-grade; trước khi chứng nhận recovery, cần chuyển checkpoint sang storage bền vững dùng chung, kiểm tra quyền truy cập và kiểm thử restart thực tế. Plan đề xuất S3/RustFS, nhưng bucket/path phải khớp cấu hình storage đang dùng.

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
