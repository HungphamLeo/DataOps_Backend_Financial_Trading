# Tổng hợp công việc: Batch API, Docker Compose và RustFS

**Ngày tổng hợp:** 16/12/2026  
**Phạm vi:** Các trao đổi về chạy `dataops_batch_api`, xử lý lỗi khởi động container, kiểm tra các pipeline/job và cấu hình RustFS trong `infra_dataops_finance_trading`.

## 1. Chạy và dọn Docker Compose

- Lệnh được hướng dẫn để dừng stack và xóa container/network cùng các named volume của project:

  ```bash
  docker compose -p infra_dataops_finance_trading down --volumes --remove-orphans
  ```

  Lưu ý: `--volumes` xóa dữ liệu nằm trong named volumes của Compose; không chạy lệnh này nếu cần giữ dữ liệu đó.
- Image của Batch API đóng gói mã nguồn vào `/app`, vì vậy lệnh chạy module được khuyến nghị là:

  ```bash
  docker compose --env-file ../.env exec dataops-batch-api python /app/__main__.py scheduler
  ```

  Cách `python -m dataops_batch_api scheduler` không tìm thấy package trong container ở cấu trúc hiện tại (`No module named dataops_batch_api`).
- Các lựa chọn job/pipeline đã được xác định từ CLI gồm Binance 4h/1d và các job TCBS EOD/BSA/margin, cùng benchmark index. Cú pháp chính xác nên đối chiếu parser hiện tại trong [__main__.py](../dataops_batch_api/__main__.py) trước khi chạy; chạy từng job riêng sẽ dùng `exec ... python /app/__main__.py <job>`.

## 2. Lỗi cú pháp Python và sửa mã

Các log cho thấy một số file Python còn sót nội dung merge conflict hoặc dòng ghi chú bị đặt như mã lệnh, khiến container không import được:

- `cli/jobs/__init__.py`: xử lý dòng mô tả có dấu em dash bị Python phân tích như code; chuẩn hóa lại docstring/import/export cho các job.
- `cli/jobs/_delta_writer.py`: bỏ conflict markers làm phát sinh `SyntaxError: invalid decimal literal`.
- `cli/ingestion/sources/client/binance_client/__init__.py`: bỏ conflict markers và khôi phục export `BinanceSpotClient`, đồng thời giữ alias tương thích `BinanceRestClient`.
- `cli/ingestion/schema/__init__.py`: chuẩn hóa export schema/model và bỏ marker gây lỗi import.
- `cli/ingestion/sources/client/tcbs_client/__init__.py`: xử lý marker còn lại và chọn export `TCBSConstants`.

Các job được rà soát và chỉnh sửa:

- `tcbs_bsa_job.py`: sửa chữ ký hàm tổng hợp BSA để nhận đủ dữ liệu mà phần gọi đang truyền; đặt docstring đúng vị trí.
- `binance_1d_job.py`: khôi phục cấu trúc schema PyArrow bị vỡ và loại phần code/helper bị đặt lẫn trong `_is_geo_blocked`.
- `tcbs_eod_job.py`: bổ sung thân nhánh `except ValueError` và khôi phục `_validate_and_map`.
- `binance_4h_job.py`, `tcbs_margin_job.py`: đã rà soát; không ghi nhận lỗi cú pháp trong lần kiểm tra đó. Có nêu một điểm ngữ nghĩa cần cân nhắc riêng về retention của Binance 4h theo `ingested_at` thay vì ngày nến.
- `binance_client/http.py`: sửa phần `from_env()` bị hỏng; tạo Spot client theo cấu hình môi trường và báo lỗi rõ ràng nếu yêu cầu Futures chưa được hỗ trợ.
- `scheduler.py`: bổ sung trigger theo lịch và ID cho job `tcbs_margin` (08:45, ngày làm việc theo cấu hình trong mã).

## 3. RustFS và công cụ `rc`

- `mc` là MinIO Client, không phải lệnh CLI được cung cấp sẵn trong image RustFS. Vì vậy container `rustfs-init` báo `/bin/sh: mc: not found`; đây là thiếu công cụ client trong container init, không phải RustFS server thiếu dữ liệu hay không tương thích S3.
- Sau khi người dùng yêu cầu giữ RustFS, cấu hình init được chuyển sang RustFS CLI `rc`, không chuyển object storage server sang MinIO.
- Compose được ghép với RustFS server `rustfs/rustfs:1.0.5` và RustFS CLI `rustfs/rc:v0.1.36` (đã pin version thay vì `latest`).
- Các thao tác init được đổi tương ứng sang `rc`: thiết lập alias đến endpoint RustFS, tạo bucket nếu chưa có, cấu hình versioning/lifecycle, tạo placeholder/prefix và liệt kê bucket.
- Credentials cho `rc` được lấy từ biến môi trường AWS-compatible đã dùng cho RustFS trong Compose.

File cấu hình liên quan: [docker-compose.yml](../infra_dataops_finance_trading/docker-compose.yml).

## 4. Nơi lưu dữ liệu

- Dữ liệu đầu ra của batch/ETL dạng Delta Lake được ghi lên object storage tương thích S3 do RustFS phục vụ.
- PostgreSQL không phải đích lưu dữ liệu batch được xác định trong các trao đổi này. Cần phân biệt dữ liệu phân tích/lake của batch trên RustFS với dữ liệu nghiệp vụ/cấu hình mà các dịch vụ backend có thể lưu trong cơ sở dữ liệu quan hệ.
- Nếu cần xác nhận tuyệt đối theo môi trường đang chạy, cần kiểm tra `.env`, cấu hình Compose và cấu hình storage của từng pipeline; giá trị thực tế phụ thuộc cấu hình triển khai.

## 5. Kiểm tra đã thực hiện và giới hạn

- Đã chạy kiểm tra biên dịch cú pháp Python (`py_compile`) trên các file được sửa; các lần kiểm tra sau khi sửa đều thành công.
- Đã kiểm tra import `cli.jobs`; import thành công sau khi xử lý các marker ở các package liên quan.
- Đã chạy `git diff --check` ở các lượt chỉnh sửa; không còn lỗi whitespace được báo ở lượt cuối tương ứng.
- Chưa xác nhận được toàn bộ stack bằng `docker compose up/exec` trong môi trường agent vì Docker Compose plugin không khả dụng ở môi trường kiểm tra. Do đó các thay đổi chưa được chứng minh bằng một lần chạy end-to-end trong container.
- Đây là tổng hợp các việc đã trao đổi/thực hiện; không khẳng định mọi sửa đổi lịch sử vẫn đang là thay đổi chưa commit trong working tree hiện tại.

## 6. Lệnh tham khảo

Chạy scheduler trong container đang chạy:

```bash
docker compose --env-file ../.env exec dataops-batch-api python /app/__main__.py scheduler
```

Xem log init RustFS:

```bash
docker compose --env-file ../.env logs -f rustfs-init
```

Gỡ stack và xóa dữ liệu named volume (hành động xóa dữ liệu):

```bash
docker compose -p infra_dataops_finance_trading down --volumes --remove-orphans
```
