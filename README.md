# 🛒 Hệ Thống Đường Ống Dữ Liệu Thương Mại Điện Tử Thời Gian Thực (IT4931 - Nhóm 3)

**Học phần:** IT4931 - Lưu trữ và Xử lý Dữ liệu Lớn (Trường CNTT&TT - Đại học Bách Khoa Hà Nội)
**Giảng viên hướng dẫn:** TS. Vũ Tuyết Trinh
**Nhóm thực hiện:** Nhóm 3

| Họ và tên | MSSV |
| ----------------------------------- | ------------- |
| **Phạm Văn Quyết** | `202416331` |
| **Vũ Việt Tiến** | `202416362` |
| **Nguyễn Xuân Hồng Quân** | `202416321` |
| **Đặng Minh Quân** | `202416323` |

---

## 📌 I. Mục Tiêu Cốt Lõi & Bài Toán Nghiệp Vụ (Mô Hình 5V)

Dự án xây dựng và triển khai một hệ thống lưu trữ và xử lý dữ liệu thương mại điện tử theo mô hình **Lambda Architecture** trên nền tảng **HDFS**, kết hợp định dạng lưu trữ hướng cột **Apache Parquet**, nén **Snappy**, và chiến lược **Partitioning** (`year=/month=/`, bổ sung `event_type=` cho luồng clickstream); đồng thời triển khai hai nhánh xử lý **Batch (Spark SQL & MLlib)** và **Streaming (Kafka & Spark Structured Streaming)** để đánh giá thực nghiệm hiệu năng truy vấn, dung lượng I/O quét và tài nguyên phần cứng.

### Phân Tích Đặc Trưng 5V Của Dữ Liệu Lớn

| Đặc trưng 5V | Thể hiện trong Hệ thống | Giải pháp Kỹ thuật Triển khai |
| -------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Volume** *(Dung lượng)* | **>1,000,000 bản ghi** giao dịch lịch sử (`Order_ID, Customer_ID, Product_ID, Price, Category, Order_Status, Timestamp`) và luồng nhật ký Clickstream. | Lưu trữ phân tán trên **HDFS** (`Block size = 128MB`, `Replication = 1`), chuyển đổi sang định dạng cột **Parquet** + nén **Snappy** + *Dictionary Encoding*. |
| **Velocity** *(Tốc độ)* | Luồng sự kiện Clickstream (`user_id, product_id, event_type, session_id, timestamp`) phát sinh liên tục theo thời gian thực. | **Apache Kafka** (`clickstream-events`, *Semantic Partitioning* theo `user_id`) kết hợp **Spark Structured Streaming** (*Sliding Window 1 phút, trượt 10 giây*). |
| **Variety** *(Đa dạng)* | Kết hợp dữ liệu bảng **CSV** có cấu trúc (giao dịch lịch sử, danh mục sản phẩm) và nhật ký **JSON** bán cấu trúc (luồng sự kiện người dùng). | Chuẩn hóa đa định dạng tại tầng **Raw Data Layer** trên HDFS trước khi hợp nhất sang Parquet tại **Refined & Partitioned Layer**. |
| **Veracity** *(Độ tin cậy)* | Xử lý **7 kiểm tra chất lượng theo chuỗi waterfall** (`1,050,000 → 1,041,203` bản ghi sạch): thiếu khóa chính (`315`), timestamp lỗi/ngoài `[2015, 2026]` (`630`), giá trị `Price` âm/`0`/`NaN`/`Inf`/`>100k` (`3,780`), `Order_Status` ngoài 5 enum (`315`), khuyết `Category` (`3,780`), `Product_ID` mồ côi (`0`), khử trùng `Order_ID` tất định (`3,757`); cùng poison pill, clock-skew và dữ liệu luồng đến muộn (*Late-Arriving Data*). | Chuỗi làm sạch 7 bước tự động `Raw → Refined`, cách ly mẫu lỗi/vi phạm vào **`quarantine_records`** (`600` mẫu), hợp nhất Batch + Speed qua view **`v_lambda_unified_sales`**, và cơ chế **Watermarking (10 phút)** trên Spark Structured Streaming chống rò rỉ *State Store*. |
| **Value** *(Giá trị)* | Cung cấp báo cáo doanh thu, Top 10 sản phẩm bán chạy (`LEFT JOIN`), phân khúc khách hàng **RFM (Spark MLlib K-Means)** và giám sát chuyển đổi thời gian thực. | Lưu trữ kết quả tổng hợp tại **PostgreSQL Serving Layer** (`11 bảng + 1 view v_lambda_unified_sales`) và trực quan hóa trên **Streamlit Dashboard** (`4` màn hình; xem ảnh chụp tại [`docs/images/`](docs/images/)). |

---

## 🏗️ II. Kiến Trúc Hệ Thống 4 Khối Cốt Lõi (Lambda Architecture)

```mermaid
flowchart TD
    subgraph Sources["DATA SOURCES"]
        CSV["Historical CSV Data (>1M Transactions)\nOrder_ID, Customer_ID, Product_ID, Price, Category, Order_Status, Timestamp"]
        GEN["Python Event Generator (Clickstream)\nuser_id, product_id, event_type, session_id, timestamp"]
    end

    subgraph Ingestion["CORE 1A: INGESTION LAYER"]
        KAFKA["Apache Kafka Cluster\nTopic: clickstream-events (3 Partitions, Key=user_id)"]
    end

    subgraph Storage["CORE 1B: HDFS DISTRIBUTED STORAGE (Block=128MB, Replication=1)"]
        RAW["1. Raw Data Layer\nImmutable WORM (CSV / JSON)"]
        REFINED["2. Refined Data Layer\nColumnar Parquet + Snappy + Row Group Tuning"]
        PART["3. Partitioned Data Layer\nTransactions: year=/month=/\nClickstream: year=/month=/event_type=/"]
        RAW --> REFINED --> PART
    end

    subgraph Processing["CORE 2 & CORE 3: SPARK PROCESSING LAYER"]
        BATCH["Batch Processing Layer (PySpark / Spark SQL & MLlib)\n- Catalyst Optimizer & Cost-Based Optimizer (CBO)\n- Revenue, Orders, Top 10 Products, RFM K-Means"]
        SPEED["Streaming Processing Layer (Spark Structured Streaming)\n- Event-Time Processing\n- Sliding Window: 1 minute (slide 10 seconds)\n- Watermarking: 10 minutes (Late Data & State Cleanup)"]
    end

    subgraph Serving["CORE 4: SERVING & VISUALIZATION LAYER"]
        PG["PostgreSQL Serving Database\nBatch Views + Real-Time Views + SQL Benchmark Metrics"]
        DASH["Streamlit Dashboard (http://localhost:8501)\nInteractive Analytics & Benchmark Visualization"]
        PG --> DASH
    end

    CSV --> RAW
    GEN --> KAFKA
    KAFKA --> SPEED
    SPEED -.->|"archive Parquet\n(year/month/event_type)"| PART
    PART --> BATCH
    BATCH --> PG
    SPEED --> PG
```

---

## 📂 III. Cấu Trúc Thư Mục Dự Án

```text
IT4931_ecommerce-data-pipeline/
├── .dockerignore                  # Loại trừ dữ liệu nặng (>5GB), .venv, .git khỏi Docker build context
├── .streamlit/
│   └── config.toml                # Cấu hình theme sáng Liquid Glass cho Streamlit Dashboard
├── docker/
│   ├── Dockerfile.generator       # Container cho Python Clickstream Event Generator
│   ├── Dockerfile.spark           # Container cho Apache Spark 3.5.1 (bitnamilegacy) + Kafka & JDBC JARs
│   └── Dockerfile.dashboard       # Container cho Streamlit Dashboard (kèm pyarrow, psutil, sql/)
├── docs/
│   ├── BAO_CAO_CHI_TIET_DU_AN_IT4931.md # Báo cáo tổng hợp chi tiết (12 phần: Lý thuyết, Code, Thực nghiệm, Giao diện & Phân công)
│   ├── ARCHITECTURE_AND_THEORY.md       # Chuyên khảo lý thuyết IT4931 (HDFS, Parquet, Kafka, Spark, Lambda)
│   ├── EXPERIMENTAL_REPORT.md           # Báo cáo kết quả thực nghiệm định lượng trên 1,050,000 bản ghi
│   └── images/                          # Ảnh chụp độ phân giải cao (2x Retina) 4 màn hình Streamlit Dashboard
│       ├── dashboard_overview.png       # Tổng quan: Hero, 6 KPIs, Lambda SVG, 3 tầng lưu trữ, 7 bước Veracity, Unified View & Quarantine
│       ├── dashboard_batch.png          # Batch Analytics: Doanh thu, Danh mục, Top 10 SP, Trạng thái đơn, RFM K-Means
│       ├── dashboard_streaming.png      # Real-time Streaming: Sliding Window 1m/10s, Phễu, Watermark 10m
│       └── dashboard_benchmark.png      # Performance Benchmark: Q1–Q4, Row Group, Physical Plans
├── notebooks/
│   └── IT4931_Ecommerce_Analysis_and_Benchmark.ipynb # Notebook phân tích, MLlib RFM & Benchmark
├── scripts/
│   ├── run_local_demo.py          # Orchestrator chạy toàn bộ pipeline >1M bản ghi & Benchmark
│   └── submit_spark_jobs.sh       # Script nạp HDFS (CSV + Clickstream JSON) và submit Spark Batch & Streaming
├── sql/
│   └── init.sql                   # Schema khởi tạo 11 bảng + 1 view (`v_lambda_unified_sales`) trên PostgreSQL
├── src/
│   ├── config.py                  # Cấu hình tập trung HDFS (128MB block), Parquet, Kafka, Spark, DB URL
│   ├── ingestion/
│   │   ├── historical_data_loader.py # Bộ sinh & chuẩn hóa >1M bản ghi / Kaggle CSV (+ derived catalog)
│   │   └── event_generator.py     # Bộ sinh sự kiện Clickstream thời gian thực & Late Data cho Kafka
│   ├── storage/
│   │   └── hdfs_storage_manager.py # Quản lý 3 tầng HDFS (Raw -> Refined Parquet/Snappy -> Partitioned)
│   ├── batch/
│   │   ├── batch_processor.py     # Xử lý Batch bằng Spark SQL (Catalyst/CBO) & Spark MLlib K-Means RFM
│   │   └── run_spark_batch_job.py # Entrypoint cho spark-submit batch ETL, analytics, storage & benchmark
│   ├── streaming/
│   │   ├── stream_processor.py    # Spark Structured Streaming (Sliding Window 1m/10s & Watermark 10m)
│   │   └── run_spark_stream_job.py # Entrypoint cho spark-submit streaming job
│   ├── benchmark/
│   │   └── sql_benchmark.py       # Thực nghiệm Benchmark SQL đối chứng 3 kiến trúc lưu trữ
│   ├── serving/
│   │   └── db_client.py           # Kết nối PostgreSQL với tự động fallback SQLite (WAL + read-only safe)
│   └── dashboard/
│       ├── ui.py                  # Hệ thống thiết kế Liquid Glass (CSS, icon, Plotly template, safe table HTML)
│       └── app.py                 # Giao diện trực quan hóa Streamlit Dashboard (4 Views)
├── tests/
│   ├── test_pipeline.py           # Kiểm thử tích hợp toàn trình (unittest.TestCase + pytest compatible)
│   └── test_edge_cases.py         # Bộ kiểm thử hồi quy, ngoại lệ & trường hợp biên (24 tests)
├── docker-compose.yml             # Triển khai 9 dịch vụ container theo đúng 5 tầng kiến trúc
├── hadoop.env                     # Cấu hình HDFS (dfs.blocksize=128MB, dfs.replication=1)
├── pyproject.toml                 # Metadata gói Python & lưu ý tương thích Python 3.10–3.11 cho PySpark
└── requirements.txt               # Danh sách thư viện Python
```

---

## 🚀 IV. Hướng Dẫn Khởi Chạy & Thực Nghiệm

### Phương Án 1: Triển Khai Toàn Bộ Cụm Hạ Tầng Với Docker Compose

1. Khởi tạo đồng bộ 9 dịch vụ container (Zookeeper, Kafka, Event Generator, HDFS NameNode, HDFS DataNode, Spark Master, Spark Worker, PostgreSQL, Streamlit Dashboard):

   ```bash
   docker compose up -d --build
   ```

2. Nạp tập dữ liệu lịch sử (>1,000,000 bản ghi) lên HDFS và kích hoạt các tác vụ Spark Batch, SQL Benchmark & Structured Streaming:

   ```bash
   bash scripts/submit_spark_jobs.sh
   ```

3. Truy cập các giao diện quản trị và trực quan hóa:
   - **Streamlit Dashboard:** `http://localhost:8501`
   - **HDFS NameNode Web UI:** `http://localhost:9870`
   - **Spark Master Web UI:** `http://localhost:8080`
   - **PostgreSQL Serving DB:** `localhost:5432` (`db=ecommerce_serving`, `user=postgres`, `password=postgres`)

### Phương Án 2: Chạy Thực Nghiệm & Kiểm Thử Trực Tiếp Trên Máy Cục Bộ (Standalone Mode)

1. Khởi tạo môi trường ảo và cài đặt thư viện (khuyến nghị Python 3.10–3.11 nếu dùng `pyspark==3.5.1`; chế độ cục bộ PyArrow/Streamlit chạy tốt trên cả Python 3.12+):

   ```bash
   python3 -m venv .venv
   # macOS / Linux:
   ./.venv/bin/pip install -r requirements.txt
   # Windows PowerShell:
   .\.venv\Scripts\pip install -r requirements.txt
   ```

2. Chạy toàn bộ đường ống dữ liệu với **1,050,000 bản ghi giao dịch** và thực nghiệm **SQL Benchmark**:

   ```bash
   # macOS / Linux:
   ./.venv/bin/python scripts/run_local_demo.py --rows 1050000 --events 3600 --force
   # Windows PowerShell:
   .\.venv\Scripts\python scripts/run_local_demo.py --rows 1050000 --events 3600 --force
   ```

3. Chạy bộ kiểm thử tự động (`unittest` — không yêu cầu `pytest` hay `pyspark`):

   ```bash
   # macOS / Linux:
   ./.venv/bin/python -m unittest discover -s tests -v
   # Windows PowerShell:
   .\.venv\Scripts\python -m unittest discover -s tests -v
   ```

4. Khởi động giao diện **Streamlit Dashboard**:

   ```bash
   # macOS / Linux:
   ./.venv/bin/python -m streamlit run src/dashboard/app.py
   # Windows PowerShell:
   .\.venv\Scripts\python -m streamlit run src/dashboard/app.py
   ```

---

## 🖼️ V. Minh Họa Giao Diện Streamlit Dashboard (`docs/images/`)

Ảnh chụp thực tế từ giao diện **Liquid Glass** (chụp trực tiếp trên dữ liệu thực nghiệm `1,050,000` bản ghi trong `data/serving_layer.db`):

| Màn hình Dashboard | Ảnh chụp độ phân giải cao | Nội dung chính |
|---|---|---|
| **1. Tổng quan (Overview)** | [`docs/images/dashboard_overview.png`](docs/images/dashboard_overview.png) (tách nửa trên/dưới: [`top`](docs/images/dashboard_overview_top.png) · [`bottom`](docs/images/dashboard_overview_bottom.png)) | 6 KPIs tổng hợp, sơ đồ luồng Lambda SVG, so sánh dung lượng 3 tầng HDFS (`94.48 → 29.13 → 29.67 MB`), bảng 7 kiểm tra **Veracity**, view hợp nhất **`v_lambda_unified_sales`** và bảng cách ly **`quarantine_records`**. |
| **2. Batch Analytics** | [`docs/images/dashboard_batch.png`](docs/images/dashboard_batch.png) | Xu hướng doanh thu & số đơn theo tháng, doanh thu theo danh mục, Top 10 sản phẩm (`LEFT JOIN`), phân bố 5 trạng thái đơn hàng, phân cụm **RFM K-Means (`k=4`)**. |
| **3. Real-time Streaming** | [`docs/images/dashboard_streaming.png`](docs/images/dashboard_streaming.png) | Thẻ cửa sổ trượt gần nhất, đồ thị chuỗi thời gian 1m/10s (`122` cửa sổ), phễu chuyển đổi, sơ đồ chồng lấn cửa sổ trượt và biểu đồ **Watermark 10 phút** (nhận vs loại). |
| **4. Performance Benchmark** | [`docs/images/dashboard_benchmark.png`](docs/images/dashboard_benchmark.png) | Bảng điểm Q1–Q4 trên 3 mô hình lưu trữ, biểu đồ Thời gian / Bytes Read / RAM, thực nghiệm kích thước **Row Group (`32–256 MB`)** và kế hoạch thực thi vật lý (*PartitionFilters / PushedFilters*). |
