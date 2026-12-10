# DataOps Test Book

Hướng dẫn chạy kiểm thử cho stream producer, backend API, batch API, processing và Protobuf. Đây là tài liệu cho local/dev/staging; không chạy smoke, live-ingestion hay component test trên production.

## 1. Quy tắc chạy test

- Dùng dữ liệu và credentials riêng cho test. Không dùng secret production hoặc các giá trị mặc định kiểu `prod_*` trong Compose.
- Test unit là mặc định an toàn. Component/E2E có thể ghi MinIO, gọi Binance/TCBS, tạo tài khoản test hoặc restart container; đọc kỹ từng bước trước khi chạy.
- Đừng xóa Docker volumes hoặc checkpoint để làm test “sạch” nếu chưa xác nhận dữ liệu có thể bỏ.
- Chạy lệnh từ repository root trừ khi có ghi chú khác. Dùng subshell để mỗi module có working directory độc lập.
- Test plan cũ từng nêu tổng số 51 và 41 tests; các con số mâu thuẫn và inventory đã lỗi thời. Không dùng chúng làm baseline. Ghi lại kết quả thực tế từ CI/test run mới.

## 2. Cấp độ kiểm thử

| Cấp | Phạm vi | Dependencies | Mục tiêu |
|---|---|---|---|
| T1 | Unit | Python/Go dependencies | Pure logic, validation, không cần container |
| T2 | Integration với mock | Mock/fixtures | Error paths và ranh giới service, không kết nối dịch vụ thật |
| T3 | Component | Một phần Docker stack | Kiểm tra service với MinIO, Redis, InfluxDB hoặc Kafka |
| T4 | E2E | Docker Compose stack | Kiểm tra pipeline và API xuyên nhiều service |
| Contract | Protobuf | Buf CLI, Git history cho breaking check | Lint schema và chặn breaking changes |

Không phải tất cả nhóm T2/T3/T4 được triển khai. Xem mục 7 trước khi gọi test chưa có.

## 3. T1: Unit tests hiện có

### Chạy Go modules

```bash
(cd dataops_stream_producer && go test ./... -v)
(cd dataops_backend_api && go test ./... -v)
```

Các test file hiện có:

| Module | Test files | Phạm vi chính |
|---|---|---|
| `dataops_stream_producer` | `pkg/configuration/configuration_test.go` | Cấu hình/CSV parsing |
| `dataops_stream_producer` | `pkg/producer/partitioner_test.go` | Symbol partitioning |
| `dataops_stream_producer` | `pkg/producer/bounded_buffer_test.go` | Bounded buffer |
| `dataops_stream_producer` | `pkg/producer/resilience_test.go` | Resilience/circuit breaker paths |
| `dataops_stream_producer` | `pkg/contracts/validator_test.go` | Contract validation |
| `dataops_backend_api` | `api/rest/rest_test.go` | REST routes/auth behavior |
| `dataops_backend_api` | `services/risk/pre_trade_test.go` | Pre-trade risk checks |

### Chạy Python modules

```bash
(cd dataops_batch_api && python -m pytest tests -q)
(cd dataops_processing && python -m pytest tests -q)
```

CI đang dùng Python 3.11 và Java 17 cho Python jobs (PySpark). Cài dependencies theo `requirements.txt` của từng module trước khi chạy.

Test files hiện có:

| Module | Test files | Phạm vi chính |
|---|---|---|
| `dataops_batch_api` | `tests/test_delta_writer.py` | Delta writer, storage options, retention |
| `dataops_batch_api` | `tests/test_job_env.py` | Job environment |
| `dataops_batch_api` | `tests/test_margin_benchmark_jobs.py` | Margin/benchmark jobs |
| `dataops_batch_api` | `tests/test_schema_models.py` | Schema model validation |
| `dataops_processing` | `tests/test_contract_validator.py` | Trade contract validation |
| `dataops_processing` | `tests/test_core_orchestrator.py` | Registry, path resolver, orchestration |
| `dataops_processing` | `tests/test_indicator_matrix_job.py` | Indicator matrix |
| `dataops_processing` | `tests/test_lakehouse_compaction.py` | Lakehouse maintenance logic; xem known issue bên dưới |
| `dataops_processing` | `tests/test_market_breadth_job.py` | Market breadth |
| `dataops_processing` | `tests/test_order_flow_job.py` | Order-flow processing |
| `dataops_processing` | `tests/test_volume_bars_job.py` | Volume bars |
| `dataops_processing` | `tests/test_vwap_job.py` | Payload parsing, watermark/VWAP sink helpers |
| `dataops_processing` | `tests/test_vwap_skew.py` | Skew handling |

Repo còn có các test scripts dưới `scripts/`, ví dụ `scripts/test_dataops_batch_sources.py` và `scripts/test_schema_models.py`; chúng không nằm trong pytest directories nói trên. Chạy riêng khi cần:

```bash
python -m pytest scripts/test_dataops_batch_sources.py scripts/test_schema_models.py -q
```

**Known issue:** implementation compaction nằm ở `dataops_processing/jobs/maintainance/lakehouse_compaction.py`, trong khi test import package `dataops_processing.jobs.maintenance`. Đồng bộ package/import trước khi coi test này là gate đáng tin cậy.

## 4. Protobuf contract checks

Các bước này tương ứng workflow `.github/workflows/ci.yml`:

```bash
buf lint dataops_protobuf
buf breaking dataops_protobuf --against '.git#branch=main,subdir=dataops_protobuf'
```

Breaking check cần Git history/branch `main` có sẵn. CI checkout dùng `fetch-depth: 0`. Chạy `buf generate` riêng nếu task yêu cầu codegen; lint/breaking không tự sinh stubs.

## 5. T3: Component tests

### MinIO / Delta Lake

Compose service keys là `minio` và `minio-init`; `dataops-minio` và `dataops-minio-init` là container names, không phải service keys.

```bash
docker compose -f infra_dataops_finance_trading/docker-compose.yml \
  up -d minio minio-init
```

Đợi `minio` healthy và `minio-init` hoàn tất trước khi chạy test. MinIO host API mặc định được publish ở `http://localhost:9010`, console ở `http://localhost:9011`; trong Docker network endpoint là `http://minio:9000`.

Cấu hình endpoint/credentials bằng environment hoặc `.env` local không commit. Không đưa password thật vào command history:

```bash
export AWS_ENDPOINT_URL=http://localhost:9010
export AWS_REGION=us-east-1
export AWS_ALLOW_HTTP=true
export AWS_S3_ALLOW_UNSAFE_RENAME=true
export DELTA_BUCKET=<test-bucket>
# Set AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY từ secret store local.
```

Unit test hiện có cho Delta writer:

```bash
(cd dataops_batch_api && python -m pytest tests/test_delta_writer.py -v)
```

Ingestion thủ công có thể gọi API ngoài và ghi bảng Delta. Chỉ chạy ở môi trường test, sau khi xác nhận symbol, bucket, table path và credentials. TCBS tests cần credential hợp lệ; bỏ qua thay vì dùng token thật trong log.

### Redis / InfluxDB

Các service keys là `redis` và `influxdb`. Khởi động đúng service cần dùng:

```bash
docker compose -f infra_dataops_finance_trading/docker-compose.yml up -d redis influxdb
```

Compose publish Redis ở `6379`, InfluxDB ở `8086`. Xác nhận health trước khi test. Chưa có các component test `tests/test_influxdb_sink.py` trong repo; không chạy lệnh cũ tham chiếu file đó.

| Component | Smoke check | Trạng thái test |
|---|---|---|
| Redis | Xác nhận health, sau đó dùng test có namespace riêng để SET/GET và TTL | Không có dedicated integration test trong test directory hiện tại |
| InfluxDB | Xác nhận `/health`, org/bucket/token test; ghi rồi query một measurement test | `tests/test_influxdb_sink.py` chưa tồn tại |
| Delta/MinIO | Ghi/đọc một bảng riêng cho test, không dùng bảng production | Có unit tests; `tests/test_integration_delta.py` chưa tồn tại |

### Batch API gRPC

Batch API expose gRPC trên host port `50051`. Nếu chạy server local, dùng Python environment của module:

```bash
(cd dataops_batch_api && python grpc_server.py)
```

Trong terminal khác, dùng `grpc-health-probe` nếu đã cài:

```bash
grpc_health_probe -addr=localhost:50051
```

Nếu health probe chưa cài, kiểm tra qua `grpc_health` Python package. Không chạy codegen ghi đè các protobuf stubs đang có như một phần của test thường; chỉ regenerate khi thay đổi schema và review các generated files.

## 6. T4: End-to-end smoke

### Chuẩn bị

Từ repository root, khởi động stack:

```bash
docker compose -f infra_dataops_finance_trading/docker-compose.yml up -d --build
docker compose -f infra_dataops_finance_trading/docker-compose.yml ps
```

Đợi dependencies healthy; `docker compose ps` là kiểm tra trạng thái, không thay thế health check thực tế.

### Chạy smoke script

Script hiện có nằm ở `scripts/smoke_test.sh` tại repository root. Chạy từ root:

```bash
bash scripts/smoke_test.sh
```

Script gọi backend mặc định ở `http://localhost:8080`, kiểm tra health, auth, một số crypto/portfolio endpoints, trace ID và container/streaming status. Nó có thể đăng ký user test và gọi service đang chạy; chỉ dùng local/dev/staging. Dùng `SMOKE_TEST_USER` và `SMOKE_TEST_PASS` cho tài khoản riêng. Không dùng `--skip-auth` trừ khi tài khoản test đã tồn tại.

Không chạy `./scripts/smoke_test.sh` sau khi `cd infra_dataops_finance_trading`: đường dẫn tương đối đó không tồn tại. Không có `scripts/wait_for_healthy.sh` trong repo hiện tại.

### Các luồng cần xác minh

| Luồng | Kiểm tra tối thiểu | Lưu ý |
|---|---|---|
| Binance realtime | Producer log, topic `binance.trade.ticks`, message hợp lệ, API ticker | Dữ liệu phụ thuộc kết nối upstream |
| Batch ingestion | Job test ghi vào bucket/table test, đọc lại Delta table | Có network/API ngoài và side effect lên storage |
| VWAP processing | Kafka input, processing log, sink InfluxDB, API VWAP | Cần dữ liệu và checkpoint đúng |
| Authentication | Login, protected route, refresh/logout theo API hiện hành | Tạo user test riêng; không dùng admin production |
| TCBS | Poller/endpoint khi token còn hiệu lực | Bỏ qua nếu không có credential được cấp phép |

Test plan cũ có endpoint backend `localhost:8000`; Compose hiện publish backend tại `8080`. Dùng port `8080`.

## 7. Những test chưa có hoặc chưa sẵn sàng

Không coi các file dưới đây là runnable test hiện hữu:

- `dataops_batch_api/tests/test_integration_delta.py`
- `dataops_processing/tests/test_influxdb_sink.py`
- `scripts/wait_for_healthy.sh`
- Contract test `tests/contract/test_enum_consistency.py`
- Các test service/auth/client/gRPC được liệt kê trong kế hoạch nhưng chưa được tạo trong các đường dẫn đó.

Cần tạo test và xác nhận prerequisites trước khi thêm chúng vào CI hoặc Definition of Done. Smoke script có sẵn nhưng không thay cho component/integration test độc lập.

## 8. CI workflow hiện tại

`.github/workflows/ci.yml` chạy:

- `buf lint` và `buf breaking` cho Protobuf.
- `go test ./...` cho hai Go modules.
- `pytest tests` cho hai Python modules.
- Multi-architecture Docker build trên push vào `main`, với `push: false`.

Workflow kiểm tra build/test nhưng không publish image và không deploy production.

## 9. Ghi nhận kết quả

Sau mỗi run, lưu tối thiểu:

| Trường | Giá trị |
|---|---|
| Commit / branch | |
| Môi trường và Compose project | |
| Lệnh test | |
| Kết quả (pass/fail/skip) | |
| Test fail và log đã lọc secret | |
| Dịch vụ ngoài cần có | |
| Known issue / follow-up | |

Không ghi JWT, API key, password, OTP, authorization header hoặc connection string có secret vào kết quả test.

## Liên quan

- [Operations runbook](runbook.md)
- [Production hardening plan](PLAN_REPO03_Trading_production.md)
- [OpenAPI specification](openapi-v1.0.0.json)
- [CI workflow](../.github/workflows/ci.yml)
