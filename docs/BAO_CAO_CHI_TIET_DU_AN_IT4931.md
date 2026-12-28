# 📘 BÁO CÁO CHI TIẾT DỰ ÁN: LÝ THUYẾT, CÔNG CỤ, PHƯƠNG PHÁP TRIỂN KHAI, CẤU TRÚC MÃ NGUỒN VÀ LUỒNG HOẠT ĐỘNG

**ĐẠI HỌC BÁCH KHOA HÀ NỘI**  
**TRƯỜNG CÔNG NGHỆ THÔNG TIN VÀ TRUYỀN THÔNG (SoICT)**  
**HỌC PHẦN: IT4931 — LƯU TRỮ VÀ XỬ LÝ DỮ LIỆU LỚN**

- **Tên đề tài:** Hệ thống Đường ống Dữ liệu Thương mại Điện tử Thời gian thực (*Real-Time E-Commerce Data Pipeline*)
- **Giảng viên hướng dẫn:** TS. Vũ Tuyết Trinh
- **Nhóm thực hiện:** Nhóm 3
  1. **Phạm Văn Quyết** — MSSV: `202416331`
  2. **Vũ Việt Tiến** — MSSV: `202416362`
  3. **Nguyễn Xuân Hồng Quân** — MSSV: `202416321`
  4. **Đặng Minh Quân** — MSSV: `202416323`

> **Đồng bộ số liệu:** Mọi con số định lượng và đường dẫn mã nguồn trong báo cáo này khớp trực tiếp với `data/serving_layer.db` (chạy `scripts/run_local_demo.py --rows 1050000 --events 3600 --force` ngày `27/12/2026`, Row Group đồng nhất `100,000` dòng giữa Unpartitioned và Partitioned Parquet) và [`EXPERIMENTAL_REPORT.md`](EXPERIMENTAL_REPORT.md).

---

## MỤC LỤC
1. [Phần 1: Bài Toán Nghiệp Vụ & Mô Hình 5V Của Dữ Liệu Lớn](#phần-1-bài-toán-nghiệp-vụ--mô-hình-5v-của-dữ-liệu-lớn)
2. [Phần 2: Cơ Sở Lý Thuyết Cốt Lõi (Tổng Hợp Từ Học Phần IT4931)](#phần-2-cơ-sở-lý-thuyết-cốt-lõi-tổng-hợp-từ-học-phần-it4931)
3. [Phần 3: Hệ Sinh Thái Công Cụ & Công Nghệ Sử Dụng](#phần-3-hệ-sinh-thái-công-cụ--công-nghệ-sử-dụng)
4. [Phần 4: Chức Năng Cụ Thể Của Từng Thư Mục, File, Class Và Hàm](#phần-4-chức-năng-cụ-thể-của-từng-thư-mục-file-class-và-hàm)
5. [Phần 5: Luồng Hoạt Động Chi Tiết Của Hệ Thống (End-to-End Workflows)](#phần-5-luồng-hoạt-động-chi-tiết-của-hệ-thống-end-to-end-workflows)
6. [Phần 6: Phương Pháp Thực Hiện & Quy Trình Vận Hành](#phần-6-phương-pháp-thực-hiện--quy-trình-vận-hành)
7. [Phần 7: Kết Quả Thực Nghiệm & Đánh Giá Hiệu Năng](#phần-7-kết-quả-thực-nghiệm--đánh-giá-hiệu-năng)

---

## Phần 1: Bài Toán Nghiệp Vụ & Mô Hình 5V Của Dữ Liệu Lớn

### 1.1. Bối cảnh và Mục tiêu Đề tài
Trong các nền tảng thương mại điện tử quy mô lớn, dữ liệu phát sinh từ hai nguồn có tính chất hoàn toàn khác biệt:
1. **Dữ liệu giao dịch lịch sử (*Batch Transaction Data*):** Tập dữ liệu đơn hàng có quy mô hàng triệu bản ghi tích lũy theo thời gian, đòi hỏi khả năng lưu trữ nén tối ưu trên đĩa, quét tuần tự thông lượng cao và phân tích chuyên sâu (doanh thu dài hạn, biên lợi nhuận sản phẩm, phân khúc khách hàng).
2. **Dữ liệu hành vi người dùng thời gian thực (*Streaming Clickstream Data*):** Luồng sự kiện tương tác (`view`, `cart`, `remove_from_cart`, `purchase`) phát sinh liên tục từng mili-giây với khả năng đến muộn (*out-of-order / late data*) do độ trễ mạng di động, đòi hỏi cơ chế xử lý luồng theo thời gian sự kiện (*Event-Time*) với độ trễ thấp.

**Mục tiêu cốt lõi của dự án:**
- Xây dựng kiến trúc đường ống dữ liệu **Lambda Architecture** kết hợp cả xử lý theo lô (**Batch Processing**) và xử lý theo luồng (**Stream Processing**) trên nền tảng lưu trữ phân tán **HDFS**.
- Tổ chức lưu trữ thành **3 phân tầng trên HDFS**: `Raw Data Layer` (CSV/JSON bất biến) $\rightarrow$ `Refined Data Layer` (định dạng cột **Apache Parquet** + nén **Snappy** + *Dictionary Encoding*) $\rightarrow$ `Partitioned Data Layer` (phân vùng theo `year=/month=/` và `year=/month=/event_type=/`).
- Thiết kế và thực thi **Kế hoạch Thực nghiệm Benchmark SQL** nhằm định lượng chính xác hiệu quả của **Predicate Pushdown**, **Partition Pruning**, và **Kích thước Row Group (`parquet.block.size`)** qua 4 chỉ số: *Thời gian thực thi (Execution Time)*, *Dung lượng dữ liệu quét (Scan Volume / Bytes Read đo từ Parquet Footer metadata)*, *Mức sử dụng CPU (`cpu_times()` delta)*, và *Mức tiêu thụ RAM (RSS)*.

### 1.2. Hiện thực hóa 5 Đặc trưng Big Data (Mô hình 5V)
| Đặc trưng 5V | Bài toán & Dữ liệu trong Dự án | Thách thức Kỹ thuật | Giải pháp Kiến trúc trong Dự án |
|---|---|---|---|
| **1. Volume** *(Dung lượng)* | **1,050,000 bản ghi** giao dịch lịch sử (`94.48 MB` CSV thô) + bảng danh mục `2,000` sản phẩm + `85,000` khách hàng (`84,987` có đơn `Completed`). | Chi phí lưu trữ cao, quét toàn bộ tệp (`Full Table Scan`) gây nghẽn I/O đĩa. | Lưu trữ trên **HDFS** (`Block = 128MB`), chuyển sang **Parquet** + nén **Snappy** + *Sort-on-Write* (Row Group `100,000` dòng đồng nhất), giảm từ `94.48 MB` xuống **`29.13 MB`** (`3.24×`, tiết kiệm `69.2%`) ở tầng Refined và **`29.67 MB`** (`3.18×`, `12` tệp tháng) ở tầng Partitioned. |
| **2. Velocity** *(Tốc độ)* | Luồng sự kiện Clickstream (`25 events/s` mặc định; thực nghiệm cục bộ `3,650` sự kiện kèm biên). | Xử lý gần thời gian thực mà không làm nghẽn hệ thống lưu trữ hay mất mát sự kiện. | Dùng **Apache Kafka** (`clickstream-events`, 3 Partitions, `key=user_id`) kết hợp **Spark Structured Streaming** với **Cửa sổ trượt 1 phút, trượt 10 giây** (`122` cửa sổ hoàn chỉnh ở tập cục bộ). |
| **3. Variety** *(Đa dạng)* | Kết hợp bảng giao dịch **CSV** có cấu trúc và nhật ký **JSONL** bán cấu trúc từ luồng sự kiện. | Sự không đồng nhất định dạng và lỗi phân tích từng dòng JSONL hỏng. | Chuẩn hóa lược đồ tại `Raw -> Refined` sang **Parquet**; phân tích JSONL **từng dòng** để cách ly dòng hỏng (`malformed_json_line`) mà không làm rơi cả tệp. |
| **4. Veracity** *(Độ tin cậy)* | Dữ liệu bẩn (`1.2%`): thiếu khóa, timestamp sai/năm `2099`, `Price` âm/`0`/`NaN`, `Order_Status` lạ, `Category` rỗng, trùng `Order_ID`, và sự kiện luồng lỗi/đến muộn. | Dữ liệu bẩn làm sai lệch doanh thu; dữ liệu luồng trễ gây rò rỉ *State Store*. | Chuỗi 7 kiểm tra waterfall loại **`8,797` dòng lỗi/trùng** (`1,050,000 → 1,041,203` dòng sạch), cách ly `600` mẫu vào `quarantine_records`, khử trùng tất định và áp dụng **Watermarking 10 phút** (`174` trễ nhận, `59` trễ loại, `30` poison pill, `10` clock-skew, `10` trùng `event_id`). |
| **5. Value** *(Giá trị)* | Trích xuất tri thức kinh doanh phục vụ ra quyết định tức thời và chiến lược dài hạn. | Kết hợp góc nhìn lịch sử chính xác với góc nhìn thời gian thực độ trễ thấp. | Tổng hợp *Batch Views* (Doanh thu, Top 10 SP `LEFT JOIN`, **RFM K-Means `k=4`**) và *Speed Views* vào **PostgreSQL/SQLite (`11 bảng + 1 view v_lambda_unified_sales`)**, trực quan hóa trên **Streamlit Liquid Glass Dashboard**. |

---

## Phần 2: Cơ Sở Lý Thuyết Cốt Lõi (Tổng Hợp Từ Học Phần IT4931)

Toàn bộ thiết kế của hệ thống dựa trên nền tảng lý thuyết của học phần **IT4931 — Lưu trữ và Xử lý Dữ liệu Lớn** (TS. Vũ Tuyết Trinh). Xem thêm phân tích chuyên sâu tại [`ARCHITECTURE_AND_THEORY.md`](ARCHITECTURE_AND_THEORY.md).

### 2.1. Kiến trúc Dữ liệu Lớn Lambda Architecture (*Bài giảng Note 8*)
- **Batch Layer (Tầng Xử lý Khối):** Quản lý tập dữ liệu gốc bất biến (*Master Dataset — Append-only*) trên HDFS và hỗ trợ tính toán lại (*Re-computation Capability*) toàn bộ *Batch Views* khi sửa lỗi logic hoặc thêm chỉ số mới.
- **Speed Layer (Tầng Xử lý Luồng):** Bù đắp độ trễ của Batch Layer bằng xử lý luồng thời gian thực qua Kafka & Spark Structured Streaming.
- **Serving Layer (Tầng Phục vụ & Eventual Consistency):** Lưu trữ, đánh chỉ mục và hợp nhất kết quả từ cả hai tầng qua view **`v_lambda_unified_sales`**, hiện thực hóa **Polyglot Persistence** (HDFS/Parquet cho quét phân tích tuần tự + PostgreSQL/SQLite cho truy vấn độ trễ thấp).

### 2.2. Hệ thống Tệp Phân tán HDFS (*Bài giảng Note 2 & Note 3*)
- **NameNode (Master):** Giữ metadata cây thư mục và ánh xạ `File -> Blocks -> DataNodes` trong RAM (`FsImage` + `EditLog`).
- **DataNode (Slave):** Lưu khối vật lý kèm CRC32 Checksum (512 bytes), gửi Heartbeat mỗi 3s và Block Report.
- **WORM & Block Size 128 MB:** `dfs.blocksize = 134217728` bytes, `dfs.replication = 1` (lab đơn nút; production `>= 3`).
- **Small Files Problem:** Batch layer dùng `coalesce`/`repartition`; riêng môi trường lab 1.05M dòng chỉ nặng `29.67 MB` sau nén nên 12 tệp phân vùng tháng trung bình `2.47 MB/tệp`, và `hdfs_query` streaming ghi mỗi 30s theo `year=/month=/event_type=/` cần compaction định kỳ khi chạy dài ngày.

### 2.3. Định dạng Hướng cột Apache Parquet & Nén Snappy (*Note 3 — Slide 41–43*)
1. **Row Group (`parquet.block.size`):** Trong thực nghiệm đối chứng SQL, cả Unpartitioned và Partitioned Parquet được căn chỉnh cùng **`100,000` dòng/RG** để đảm bảo so sánh công bằng (*apples-to-apples*).
2. **Column Chunk & Page (`parquet.page.size = 1 MB`):** Chỉ đọc đúng cột có trong `SELECT` (**Column Projection**).
3. **Dictionary Encoding + Snappy:** Nén mạnh các cột ít giá trị phân biệt (`Category`, `Order_Status`, `Brand`).
4. **Footer Statistics & Predicate Pushdown (`PushedFilters`):** Lưu `min`/`max`/`null_count` giúp bỏ qua Row Group không khớp điều kiện lọc.
5. **Partition Pruning (`PartitionFilters`):** Cấu trúc Hive `year=YYYY/month=MM/` giúp bỏ qua `10–11/12` thư mục tháng ở `Q1`/`Q4`.

### 2.4. Hệ thống Nhắn tin Phân tán Apache Kafka (*Bài giảng Note 5*)
- **Topic & Partitions:** `clickstream-events` gồm **3 Partitions** với **Semantic Partitioning (`key = user_id`)** đảm bảo thứ tự sự kiện theo từng người dùng trong cùng partition.
- **Độ bền ghi:** Producer đặt `acks = 'all'`; *lưu ý lab:* Docker Compose chạy 1 Kafka Broker (`RF = 1` → `ISR = 1`), chưa có dự phòng failover đa broker.

### 2.5. Apache Spark: Batch SQL, MLlib & Structured Streaming
- **Catalyst, CBO & AQE:** Bật `spark.sql.cbo.enabled=true`, `spark.sql.adaptive.enabled=true`, `spark.sql.session.timeZone=UTC`, và `dropDuplicates(["Product_ID"])` trước `LEFT JOIN`.
- **Spark Structured Streaming (Spark 3.5+):**
  - Nhánh `update` (`serving_query` + `category_query`) đưa thẳng `valid_stream` (đã gắn `.withWatermark("event_timestamp", ...)`) vào `groupBy(F.window(...))` và **idempotent upsert** (`ON CONFLICT DO UPDATE`) — **không** nối chuỗi `dropDuplicates` stateful trước `groupBy` (tránh `AnalysisException` của `UnsupportedOperationChecker`).
  - Nhánh `append` (`hdfs_query`) dùng `.dropDuplicatesWithinWatermark(["event_id"])` để khử trùng có giới hạn state store.
  - Nhánh Dead-Letter (`quarantine_query`) cắt ngắn `record_key` (128 ký tự) và `raw_payload` (1,000 ký tự) khớp `sql/init.sql`, bắt cả `event_type IS NULL` và `isnan(price)`.

---

## Phần 3: Hệ Sinh Thái Công Cụ & Công Nghệ Sử Dụng

| Tầng Kiến Trúc | Công Cụ / Thư Viện | Phiên Bản / Image | Vai Trò Trong Hệ Thống |
|---|---|---|---|
| **Đóng gói Hạ tầng** | **Docker & Docker Compose** | Compose Spec (bỏ `version:`) | Điều phối 9 dịch vụ container qua mạng `ecommerce-bigdata-net` kèm `.dockerignore` loại trừ >5.4 GB dữ liệu. |
| **Tầng Thu thập** | **Apache Zookeeper** | `confluentinc/cp-zookeeper:7.5.0` | Điều phối cụm Kafka; healthcheck TCP `/dev/tcp/127.0.0.1/2181`. |
| **Tầng Thu thập** | **Apache Kafka** | `confluentinc/cp-kafka:7.5.0` | Quản lý topic `clickstream-events` (3 Partitions). |
| **Tầng Thu thập** | **`kafka-python-ng`** | `2.2.2` | Kafka Producer gửi JSON clickstream kèm `key=user_id`. |
| **Tầng Lưu trữ** | **Apache Hadoop HDFS** | `bde2020/hadoop-*:2.0.0-hadoop3.2.1-java8` | NameNode (`9870`/`9000`) & DataNode (`9864`); *lưu ý:* image `amd64`. |
| **Định dạng Lưu trữ** | **Apache Parquet & PyArrow** | `pyarrow==16.1.0` (Docker) / `26.0.1` (`.venv`) | Lưu trữ cột, Snappy, Dictionary, Footer `min/max`. |
| **Tầng Xử lý** | **Apache Spark (PySpark)** | `bitnamilegacy/spark:3.5.1-debian-12-r7` | Tích hợp sẵn Kafka + PostgreSQL JDBC JARs trong image (`curl -fsSL`). |
| **Tầng Phục vụ** | **PostgreSQL & SQLite Fallback** | `postgres:15-alpine` / `SQLAlchemy` | Lưu **11 bảng + 1 view**, `REQUIRE_POSTGRES=true` trong Docker; SQLite WAL cục bộ (read-only safe). |
| **Tầng Trực quan hóa** | **Streamlit & Plotly** | `streamlit==1.35.0` (Docker) / `1.67.0` (`.venv`) | Liquid Glass Dashboard 4 Views (`ui.py` + `app.py`) với CSS selector kép 1.35 + 1.67 và chống XSS `<script>`. |
| **Kiểm thử & Đo lường** | **`unittest` & `psutil`** | stdlib / `psutil` | 25 kiểm thử tự động (`test_pipeline.py` + `test_edge_cases.py`), đo CPU delta & RAM RSS. |

---

## Phần 4: Chức Năng Cụ Thể Của Từng Thư Mục, File, Class Và Hàm

### 4.1. Sơ đồ Cây Thư mục Toàn Dự án
```text
IT4931_ecommerce-data-pipeline/
├── .dockerignore                  # Loại trừ .git, .venv, data/dataset kaggle/, raw/refined/partitioned, *.pdf
├── .gitignore                     # Bỏ qua dữ liệu nặng (>5.4GB), checkpoints, *.db-wal/*.db-shm, PDF tạm
├── .streamlit/
│   └── config.toml                # Cấu hình theme sáng Liquid Glass
├── docker-compose.yml             # 9 dịch vụ container phân theo 5 tầng (Zookeeper, Kafka, HDFS, Spark, PG, Streamlit)
├── hadoop.env                     # Cấu hình core-site.xml & hdfs-site.xml (block=128MB, replication=1)
├── pyproject.toml                 # Metadata dự án & khuyến nghị Python 3.10–3.11 cho pyspark==3.5.1
├── requirements.txt               # Thư viện Python cho Docker/standalone
├── README.md                      # Hướng dẫn tổng quan & lệnh chạy macOS/Linux/Windows
├── docker/
│   ├── Dockerfile.generator       # Image Python Clickstream Event Generator
│   ├── Dockerfile.spark           # Image bitnamilegacy/spark:3.5.1 + Kafka/Postgres JARs + sql/
│   └── Dockerfile.dashboard       # Image Streamlit + pyarrow + psutil + sql/ (không COPY data nặng)
├── sql/
│   └── init.sql                   # DDL khởi tạo 11 bảng, 4 chỉ mục & 1 view v_lambda_unified_sales
├── src/
│   ├── config.py                  # Cấu hình tập trung HDFS, Parquet, Kafka, Streaming, DB URL (URL.create)
│   ├── ingestion/
│   │   ├── historical_data_loader.py  # Sinh >1M bản ghi CSV & chuyển đổi Kaggle CSV (+ derived catalog)
│   │   └── event_generator.py         # Sinh Clickstream thời gian thực, biên 600s/601s & Kafka Producer
│   ├── storage/
│   │   └── hdfs_storage_manager.py    # ETL 3 tầng (Spark + PyArrow), Row Group aligned, quarantine, atomic swap
│   ├── batch/
│   │   ├── batch_processor.py         # Spark SQL / Pandas analytics & RFM K-Means (guard k<=1, LEFT JOIN)
│   │   └── run_spark_batch_job.py     # Entrypoint spark-submit Batch ETL + Storage + RowGroup + Analytics + Benchmark
│   ├── streaming/
│   │   ├── stream_processor.py        # Spark Structured Streaming + event-driven local sliding window (no OOM)
│   │   └── run_spark_stream_job.py    # Entrypoint spark-submit Streaming
│   ├── benchmark/
│   │   └── sql_benchmark.py           # Benchmark 4 truy vấn Q1–Q4 (PyArrow local & Spark AQE plan unwrap)
│   ├── serving/
│   │   └── db_client.py               # Client PostgreSQL/SQLite (WAL, advisory lock, normalize Timestamp, close())
│   └── dashboard/
│       ├── ui.py                      # Design system Liquid Glass (dual CSS 1.35/1.67, safe JSON XSS escaping)
│       └── app.py                     # Ứng dụng Streamlit 4 views (Tổng quan, Batch, Streaming, Benchmark)
├── scripts/
│   ├── run_local_demo.py          # Orchestrator chạy trọn gói 1.05M dòng & Benchmark cục bộ
│   └── submit_spark_jobs.sh       # Sinh dữ liệu + clickstream JSON, upload HDFS & submit Spark jobs
├── notebooks/
│   └── IT4931_Ecommerce_Analysis_and_Benchmark.ipynb
├── tests/
│   ├── test_pipeline.py           # Kiểm thử tích hợp E2E (unittest.TestCase + pytest)
│   └── test_edge_cases.py         # Kiểm thử hồi quy & biên (24 tests)
└── docs/
    ├── BAO_CAO_CHI_TIET_DU_AN_IT4931.md
    ├── ARCHITECTURE_AND_THEORY.md
    └── EXPERIMENTAL_REPORT.md
```

### 4.2. Giải thích Chi tiết Từng File Chính
- **[`docker-compose.yml`](../docker-compose.yml):** Khởi chạy 9 container trên mạng `ecommerce-bigdata-net`, có `healthcheck` đúng cho Zookeeper (`/dev/tcp/127.0.0.1/2181`), Streamlit (Python `urllib.request`), `SPARK_MASTER_URL=spark://spark-master-service:7077` trên master, `condition: service_healthy` cho worker, `REQUIRE_POSTGRES: "true"` trên dashboard, và mount `./sql:/app/sql:ro`.
- **[`hadoop.env`](../hadoop.env):** Thiết lập `fs.defaultFS`, `dfs.blocksize=134217728` (128 MB) và `dfs.replication=1`.
- **[`sql/init.sql`](../sql/init.sql):** Khởi tạo **11 bảng** (`batch_revenue_summary`, `batch_top_products`, `batch_order_status_summary`, `batch_customer_segments`, `data_quality_report`, `streaming_window_metrics`, `streaming_category_metrics`, `benchmark_results`, `storage_comparison`, `rowgroup_experiments`, `quarantine_records`), **4 chỉ mục**, và **1 view hợp nhất** `v_lambda_unified_sales`. Các cột tỷ lệ (`profit_margin_pct`, `conversion_rate_pct`, `compression_ratio`) được mở rộng lên `NUMERIC(10, 2)` để chống tràn số.
- **[`src/config.py`](../src/config.py):** 4 dataclass bất biến (`HDFSConfig`, `KafkaConfig`, `StreamingConfig`, `DatabaseConfig`); `sqlalchemy_postgres_url` dùng `sqlalchemy.engine.URL.create()` để mã hóa an toàn ký tự đặc biệt trong mật khẩu.
- **[`src/ingestion/historical_data_loader.py`](../src/ingestion/historical_data_loader.py):** Sinh 1,050,000 giao dịch + 2,000 sản phẩm; bộ chuyển đổi Kaggle CSV theo chunk loại mặc định `view`, xử lý `NaN` (không bao giờ sinh `"CUST_nan"` / `"PROD_nan"`), ép số nguyên (`"CUST_555"`, không `".0"`), parse timestamp nhanh không cảnh báo, và hỗ trợ tạo `products_catalog.csv` tương ứng.
- **[`src/ingestion/event_generator.py`](../src/ingestion/event_generator.py):** Sinh clickstream theo phiên, phủ đúng biên watermark `600s`/`601s`, tiêm anomaly (`inject_edge_cases=True`), dùng RNG có seed, và hỗ trợ tốc độ tối thiểu `0.1 eps`.
- **[`src/storage/hdfs_storage_manager.py`](../src/storage/hdfs_storage_manager.py):**
  - `build_spark_session()`: ép `spark.sql.session.timeZone=UTC`, chỉ gọi `.master(...)` khi `SPARK_MASTER_URL` được đặt rõ.
  - `HDFSStorageManager`: ETL 7 bước Veracity trên cả Spark và PyArrow, chuẩn hóa `Timestamp` (bỏ hậu tố `" UTC"`), trim `Order_Status`, `dtype=str` cho khóa CSV, parse JSONL từng dòng, hoán đổi thư mục nguyên tử `_atomic_replace_directory()`, đo nén/Row Group trực tiếp từ Footer metadata, và căn chỉnh **`100,000` dòng/RG** cho cả Unpartitioned và Partitioned Parquet.
- **[`src/batch/batch_processor.py`](../src/batch/batch_processor.py) & [`src/batch/run_spark_batch_job.py`](../src/batch/run_spark_batch_job.py):** Tổng hợp doanh thu tháng/danh mục, Top 10 sản phẩm bằng **`LEFT JOIN`** (bảo toàn `Product_ID` mồ côi, khử trùng catalog trước khi join, đồng nhất công thức biên lợi nhuận gộp gia quyền doanh thu `SUM(Price - Base_Cost) / NULLIF(SUM(Price), 0) * 100`), thống kê 5 trạng thái đơn, và phân cụm RFM K-Means `k=4` (chặn crash `k=1` trên Spark MLlib). `run_spark_batch_job.py` ghi thêm `storage_comparison`, `rowgroup_experiments`, và `quarantine_records`.
- **[`src/streaming/stream_processor.py`](../src/streaming/stream_processor.py) & [`src/streaming/run_spark_stream_job.py`](../src/streaming/run_spark_stream_job.py):** Spark Structured Streaming 4 query (`serving_query`, `category_query`, `hdfs_query` với `dropDuplicatesWithinWatermark`, `quarantine_query`). Bản cục bộ dùng sinh cửa sổ theo sự kiện (*event-driven*, **không** dùng `pd.date_range` dày nên chịu được timestamp `1970-01-01` dưới 1s), loại cửa sổ đuôi dở dang `w_end > max_accepted_ts` khi tồn tại cửa sổ đủ 60s, và vẫn ghi cửa sổ chỉ chứa sự kiện trễ bị loại.
- **[`src/benchmark/sql_benchmark.py`](../src/benchmark/sql_benchmark.py):** 4 truy vấn Q1–Q4 (1 warm-up + 3 timed median), tự nhận diện năm/tháng thực tế trên đĩa, `pd.to_numeric` chống `Price` bẩn ở CSV, glob `*.parquet` ở tầng Refined, đặt đúng `partition_pruning_active` chỉ cho `Q1`/`Q4`, gắn nhãn rõ `[PyArrow Local Scan — Catalyst Equivalent]` cho chế độ cục bộ, và sửa `_extract_spark_scan_metrics()` để gỡ `AdaptiveSparkPlanExec.finalPhysicalPlan()` / `QueryStageExec.plan()` đọc `filesSize` + `numOutputRows`.
- **[`src/serving/db_client.py`](../src/serving/db_client.py):** Chuẩn hóa `pd.Timestamp` / `datetime` / `np.datetime64` trong `upsert_dataframe()`, SQLite `busy_timeout=5000` + WAL chỉ bật khi ghi (không làm bẩn file `.db` khi mở read-only), `CREATE VIEW IF NOT EXISTS` cho SQLite, advisory lock cho PostgreSQL, `replace_rows_by_column()`, và `close()`.
- **[`src/dashboard/ui.py`](../src/dashboard/ui.py) & [`src/dashboard/app.py`](../src/dashboard/app.py):** Giao diện **Liquid Glass** (4 views: `Tổng quan`, `Batch Analytics`, `Real-time Streaming`, `Benchmark`), bảng HTML/JS sắp xếp & phân trang có escape `<`/`>`/`&` chống XSS, CSS selector kép hỗ trợ cả Streamlit `1.35` và `1.67`, khóa nút sinh clickstream mô phỏng khi kết nối live PostgreSQL, sửa SVG `<defs>` cho mobile, sửa `ranked()` khi `best == 0.0`, sửa nhánh giải thích Q2, nhãn `"Quét (metadata)"`, và ghi đúng `"11 bảng · 1 view"`.

---

## Phần 5: Luồng Hoạt Động Chi Tiết Của Hệ Thống (End-to-End Workflows)

### 5.1. Luồng 1: Thu thập, Làm sạch Veracity & Lưu trữ 3 Tầng HDFS (Core 1)
```mermaid
sequenceDiagram
    autonumber
    participant Source as Historical CSV / Kaggle
    participant Loader as historical_data_loader.py
    participant Raw as HDFS Layer 1: Raw (/data/raw)
    participant Mgr as HDFSStorageManager
    participant Ref as HDFS Layer 2: Refined (/data/refined)
    participant Part as HDFS Layer 3: Partitioned (/data/partitioned)
    participant DB as Serving DB (PostgreSQL/SQLite)

    Source->>Loader: Sinh / chuyển đổi 1,050,000 giao dịch + 2,000 SP
    Loader->>Raw: Lưu transactions.csv (94.48 MB) & products_catalog.csv (WORM)
    Raw->>Mgr: Đọc thô (dtype=str cho khóa) + JSONL từng dòng
    Note over Mgr: Waterfall 7 bước Veracity:<br/>1. Lọc khóa thiếu (315)<br/>2. Lọc timestamp lỗi/ngoài [2015,2026] (630)<br/>3. Lọc Price <= 0/NaN/Inf/>100k (3,780)<br/>4. Lọc Order_Status lạ (315)<br/>5. Điền khuyết Category từ catalog (3,780)<br/>6. Kiểm tra Orphan Product_ID (0)<br/>7. Khử trùng Order_ID tất định (3,757)<br/>→ Còn 1,041,203 bản ghi sạch (Sort-on-Write)
    Mgr->>Ref: Ghi Unpartitioned Parquet (Snappy, 100k rows/RG → 29.13 MB)
    Mgr->>Part: Atomic swap Partitioned Parquet year=/month=/ (100k rows/RG → 29.67 MB, 12 tệp)
    Mgr->>DB: Ghi data_quality_report, storage_comparison, rowgroup_experiments, quarantine_records
```

### 5.2. Luồng 2: Xử lý Luồng Thời gian thực với Kafka, Sliding Window & Watermarking (Core 3)
```mermaid
sequenceDiagram
    autonumber
    participant Gen as ClickstreamEventGenerator
    participant Kafka as Apache Kafka (clickstream-events)
    participant Spark as Spark Structured Streaming
    participant HDFS as HDFS Partitioned Clickstream
    participant DB as Serving DB (PostgreSQL)

    loop Liên tục (mặc định 25 events/s)
        Gen->>Kafka: Publish JSON event (key = user_id)
    end
    Kafka->>Spark: Consume micro-batch (startingOffsets=earliest)
    Spark->>Spark: Parse JSON, chuẩn hóa UTC, lọc valid_cond
    par Nhánh lỗi (DLQ)
        Spark->>DB: Append quarantine_records (record_key <= 128, payload <= 1000)
    and Nhánh Update (Serving Views)
        Spark->>Spark: Watermark 10m + Window 1m/10s (window + category)
        Spark->>DB: Upsert streaming_window_metrics & streaming_category_metrics
    and Nhánh Append (HDFS Archive)
        Spark->>Spark: dropDuplicatesWithinWatermark(["event_id"])
        Spark->>HDFS: Append Parquet year=/month=/event_type=/
    end
```

### 5.3. Luồng 3: Batch Analytics, MLlib RFM & Thực nghiệm Benchmark SQL
```mermaid
flowchart LR
    subgraph Storage["HDFS 3-Tier Storage"]
        CSV["(1) Raw CSV\n94.48 MB"]
        UNPART["(2) Unpartitioned Parquet\n29.13 MB (100k RG)"]
        PART["(3) Partitioned Parquet\n29.67 MB (12 tệp, 100k RG)"]
        PROD["Products Catalog Parquet"]
    end

    subgraph Batch["BatchProcessor (Core 2)"]
        SQL["Spark SQL / Pandas\n(LEFT JOIN, CBO)"]
        ML["RFM K-Means (k=4)"]
    end

    subgraph Bench["SQLBenchmarkRunner (Section IV)"]
        Q["Q1, Q2, Q3, Q4\n(1 warm-up + 3 median)"]
    end

    subgraph Serving["Serving & Visualization (Core 4)"]
        PG[("PostgreSQL / SQLite\n11 bảng + 1 view")]
        ST["Streamlit Liquid Glass\n4 Views"]
    end

    PART --> SQL
    PROD --> SQL
    PART --> ML
    SQL --> PG
    ML --> PG

    CSV --> Q
    UNPART --> Q
    PART --> Q
    PROD --> Q
    Q --> PG --> ST
```

---

## Phần 6: Phương Pháp Thực Hiện & Quy Trình Vận Hành

Dự án hỗ trợ **chế độ kép**:
1. **Chế độ cụm Docker Compose:** `docker compose up -d --build` và `bash scripts/submit_spark_jobs.sh` (đã gia cố tĩnh; máy phát triển hiện chưa bật Docker daemon).
2. **Chế độ cục bộ tốc độ cao (Standalone Local Mode):**

```bash
# macOS / Linux (thay ./.venv/bin/ bằng .\.venv\Scripts\ trên Windows PowerShell)
./.venv/bin/python -m unittest discover -s tests -v
./.venv/bin/python scripts/run_local_demo.py --rows 1050000 --events 3600 --force
./.venv/bin/streamlit run src/dashboard/app.py
```

---

## Phần 7: Kết Quả Thực Nghiệm & Đánh Giá Hiệu Năng

### 7.1. Hiệu quả Nén & Tổ chức Lưu trữ trên 3 Tầng HDFS (Row Group `100,000` dòng đồng nhất)
- **Raw CSV (Baseline):** `94.48 MB` (`1.00×`, `1` tệp).
- **Refined Unpartitioned Parquet (Snappy + Dictionary):** **`29.13 MB`** (`3.24×`, tiết kiệm **`69.2%`**, `1` tệp).
- **Partitioned Parquet (`year=/month=/`):** **`29.67 MB`** (`3.18×`, `12` tệp tháng, TB `2.47 MB/tệp`, lớn hơn Refined `0.54 MB` do footer & dictionary riêng của 12 thư mục tháng).

### 7.2. Thực nghiệm Row Group (`parquet.block.size`)
| Mục tiêu | Thời gian ghi | Dung lượng | Truy vấn TB | Quét (metadata) | RAM RSS | Ghi chú |
|---:|---:|---:|---:|---:|---:|---|
| `32 MB` | `0.278s` | `27.12 MB` | **`0.0101s`** | `4.513 MB` | `1,334.59 MB` | `5/5` RGs |
| `64 MB` | `0.257s` | `26.76 MB` | `0.0121s` | `4.291 MB` | `1,414.64 MB` | `3/3` RGs |
| `128 MB` | `0.240s` | `26.65 MB` | `0.0217s` | `4.243 MB` | `1,494.95 MB` | `2/2` RGs |
| `256 MB` | `0.227s` | **`26.37 MB`** | `0.0164s` | **`4.137 MB`** | `1,517.17 MB` | `1/1` RGs |

### 7.3. Batch Layer & Speed Layer Highlights
- **Đơn hàng sạch:** `1,041,203` (`791,180` Completed = `75.99%`, doanh thu **`$491,080,749.92`**; đỉnh tháng `2025-11` đạt `$59,148,941.22`).
- **Top 3 sản phẩm:** #1 `HP Notebook Series-101` (`$29,485,983.52`), #2 `ASUS Notebook Series-109` (`$19,074,017.28`), #3 `Samsung Tv Series-110` (`$10,332,529.34`).
- **RFM K-Means (`k=4`, `84,987` khách có đơn hoàn tất):** `Champions` `16,291` KH (`31.65%` DT, chi tiêu TB `$9,540.64`); `Loyal` `33,832` KH (`42.51%` DT); `Potential` `26,247` KH (`18.87%` DT); `At-Risk` `8,617` KH (`6.97%` DT).
- **Speed Layer (`3,650` sự kiện → `122` cửa sổ hoàn chỉnh, `1,623` dòng category):** `174` trễ nhận, `59` trễ loại, `30` poison pill, `10` clock-skew, `10` trùng `event_id`; cửa sổ cuối trong `v_lambda_unified_sales` (`2026-12-27 03:04:20 → 03:05:20`) đạt **`566` sự kiện, `52` lượt mua, `$61,538.24` (`13.23%`)**.

### 7.4. Kết quả Thực nghiệm Benchmark SQL (Apples-to-Apples, `100,000` rows/RG)
| Truy Vấn | CSV Baseline | Unpartitioned Parquet | Partitioned Parquet | Nhận xét |
|---|---|---|---|---|
| **Q1 (`year=2025, month=11`)** | `0.4887s` / `94.475 MB` | `0.0100s` / `2.477 MB` (`49.07×`, `-97.38%`) | **`0.0088s` / `1.540 MB` (`55.24×`, `-98.37%`)** | Partition Pruning (`1/12` tệp) thắng rõ |
| **Q2 (`Price>650 & smartphone`)** | `0.4778s` / `94.475 MB` | **`0.0188s` / `13.048 MB` (`25.37×`, `-86.19%`)** | `0.0190s` / `13.211 MB` (`25.10×`, `-86.02%`) | Ngang nhau khi cùng kích thước RG (không pruning) |
| **Q3 (Full History Group By)** | `0.5334s` / `94.475 MB` | **`0.0382s` / `13.055 MB` (`13.97×`, `-86.18%`)** | `0.0474s` / `13.338 MB` (`11.24×`, `-85.88%`) | Unpartitioned nhanh hơn (1 tệp vs 12 tệp) |
| **Q4 (Join + `month IN (11,12)`)** | `0.4935s` / `94.475 MB` | **`0.0201s`** / `3.324 MB` (`24.50×`, `-96.48%`) | `0.0209s` / **`3.222 MB`** (`23.63×`, `-96.59%`) | Pruning giảm I/O tối đa (`2/12` tệp); thời gian sát nhau do chi phí JOIN |

---
*Báo cáo được biên soạn và kiểm chứng thực nghiệm bởi Nhóm 3 — Học phần IT4931 (Lưu trữ và Xử lý Dữ liệu Lớn).*
