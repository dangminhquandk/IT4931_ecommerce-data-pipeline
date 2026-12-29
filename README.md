<div align="center">

# 🛒 Real-Time E-Commerce Data Pipeline (Lambda Architecture)

**Học phần IT4931 — Lưu trữ và Xử lý Dữ liệu Lớn · Nhóm 3 · SoICT, Đại học Bách Khoa Hà Nội**
<br/>
*Giảng viên hướng dẫn: TS. Vũ Tuyết Trinh*

<p>
  <a href="https://github.com/pvq-vn/IT4931_ecommerce-data-pipeline/actions/workflows/ci.yml">
    <img src="https://github.com/pvq-vn/IT4931_ecommerce-data-pipeline/actions/workflows/ci.yml/badge.svg" alt="CI" />
  </a>
  <img src="https://img.shields.io/badge/Python-3.10%E2%80%933.12-3776AB?logo=python&logoColor=white" alt="Python" />
  <img src="https://img.shields.io/badge/Apache%20Spark-3.5.1-E25A1C?logo=apachespark&logoColor=white" alt="Spark" />
  <img src="https://img.shields.io/badge/Apache%20Kafka-3.5-231F20?logo=apachekafka&logoColor=white" alt="Kafka" />
  <img src="https://img.shields.io/badge/HDFS-Parquet%20%2B%20Snappy-66CCFF?logo=apachehadoop&logoColor=1E293B" alt="HDFS Parquet" />
  <img src="https://img.shields.io/badge/PostgreSQL-15-4169E1?logo=postgresql&logoColor=white" alt="PostgreSQL" />
  <img src="https://img.shields.io/badge/Streamlit-Dashboard-FF4B4B?logo=streamlit&logoColor=white" alt="Streamlit" />
  <img src="https://img.shields.io/badge/Tests-25%2F25%20PASS-16A34A" alt="Tests" />
  <a href="LICENSE">
    <img src="https://img.shields.io/badge/License-MIT-64748B" alt="MIT License" />
  </a>
</p>

<p>
  <a href="#-i-kết-quả-thực-nghiệm-nổi-bật">Kết quả</a> ·
  <a href="#-ii-kiến-trúc-hệ-thống--triển-khai-docker">Kiến trúc</a> ·
  <a href="#-iii-tài-liệu-báo-cáo--slide-bảo-vệ">Báo cáo &amp; Slide</a> ·
  <a href="#-iv-minh-họa-dashboard">Dashboard</a> ·
  <a href="#-v-xử-lý-ngoại-lệ--trường-hợp-biên">Ngoại lệ &amp; Biên</a> ·
  <a href="#-vi-khởi-chạy-nhanh">Khởi chạy</a> ·
  <a href="#-viii-nhóm-thực-hiện">Nhóm 3</a>
</p>

</div>

---

Hệ thống đường ống dữ liệu thương mại điện tử end-to-end theo **kiến trúc Lambda 5 tầng**, kết hợp:
- **Batch Layer:** Lưu trữ phân tầng 3 lớp trên **HDFS** (`Raw CSV → Refined Parquet/Snappy → Partitioned year=/month=/`), làm sạch **7 bước Veracity** và phân tích lịch sử / phân khúc khách hàng **RFM K-Means** bằng **Apache Spark SQL & MLlib**.
- **Speed Layer:** Thu nhận sự kiện clickstream thời gian thực qua **Apache Kafka** (3 partitions, `key=user_id`), xử lý bằng **Spark Structured Streaming** (cửa sổ trượt `1 phút / trượt 10 giây`, **Dynamic Watermark 10 phút**, lưu trữ ngược về HDFS Partitioned Parquet và cách ly dữ liệu lỗi vào `quarantine_records`).
- **Serving & Visualization:** Hợp nhất góc nhìn lịch sử và thời gian thực tại **PostgreSQL 15** (tự fallback sang SQLite cục bộ khi demo standalone) qua khung nhìn `v_lambda_unified_sales`, trình diễn trên **Streamlit Dashboard 4 màn hình**.

---

## 📊 I. Kết Quả Thực Nghiệm Nổi Bật

Toàn bộ số liệu được trích xuất trực tiếp từ cơ sở dữ liệu [`data/serving_layer.db`](data/serving_layer.db) (tập thực nghiệm `1,050,000` giao dịch lịch sử + `3,650` sự kiện clickstream, kích thước Row Group đồng nhất `100,000` dòng).

| Hạng mục | Chỉ số đo được | Chi tiết |
| :--- | :---: | :--- |
| **Làm sạch dữ liệu (Veracity)** | `1,050,000 → 1,041,203` | 7 bước lọc tuần tự, loại/khử trùng `8,797` bản ghi (`99.16%` sạch), lưu `600` mẫu kiểm toán trong `quarantine_records` |
| **Tối ưu lưu trữ (Parquet + Snappy)** | **`3.24×`** (`-69.2%`) | Raw CSV `94.48 MB` → Refined Parquet `29.13 MB` → Partitioned Parquet `29.67 MB` (`3.18×`, `12` tệp tháng) |
| **Phân tích khối (Batch Analytics)** | **`$491.08M`** | `791,180` đơn Completed (`75.99%`), đỉnh T11/2025 (`$59.15M`), `84,987` khách hàng trên `4` cụm RFM K-Means |
| **Xử lý luồng (Speed Layer)** | **`122` cửa sổ** | Chặn `30` poison pills, `10` clock-skew (`+25p`), `10` trùng `event_id`; nhận `174` & loại `59` sự kiện trễ qua Watermark `10 phút`; cửa sổ 60s cuối: `52` mua / `$61,538.24` |
| **Benchmark SQL (Q1 Partition Pruning)** | **`55.24×`** (`-98.37%` I/O) | `0.0088s` / `1.540 MB` so với Raw CSV (`0.4887s` / `94.475 MB`); làm rõ đánh đổi của phân vùng ở Q2 (`25.10×` vs `25.37×`) & Q3 (`11.24×` vs `13.97×`) |
| **Kiểm thử tự động & CSDL** | **`25 / 25 PASS`** | `11` bảng (đủ khóa chính) + `4` chỉ mục + `1` view `v_lambda_unified_sales`; hỗ trợ dữ liệu Kaggle thực tế (`orders_1m.csv` / `2019-Oct.csv`) |

### Ánh xạ Đặc trưng 5V của Dữ liệu Lớn

| 5V | Biểu hiện dữ liệu | Giải pháp kỹ thuật |
| :--- | :--- | :--- |
| **Volume** | `1,050,000` giao dịch (`94.48 MB`), `2,000` SP, `85,000` KH; tương thích Kaggle `5.67 GB` | HDFS Block `128 MB`, Parquet + Snappy + Dictionary Encoding + đọc chunk `200,000` dòng |
| **Velocity** | Clickstream `25 sự kiện/giây` (`3,650` SK thực nghiệm) | Kafka `3 partitions` (`key=user_id`) + Sliding Window `1m/10s` |
| **Variety** | Bảng có cấu trúc (CSV) + nhật ký bán cấu trúc (JSONL) | Chuẩn hóa lược đồ tập trung tại Refined Parquet; đọc JSONL từng dòng |
| **Veracity** | `1.2%` nhiễu lịch sử + `6%` trễ + `50` sự kiện biên/lỗi | Waterfall 7 bước, bảng `quarantine_records` (DLQ), Dynamic Watermark `10 phút` |
| **Value** | Báo cáo chiến lược dài hạn + giám sát tức thời | View hợp nhất `v_lambda_unified_sales`, RFM K-Means (`k=4`), Dashboard 4 màn hình |

---

## 🏗️ II. Kiến Trúc Hệ Thống & Triển Khai Docker

### 1. Sơ đồ Kiến trúc Lambda 5 Tầng

![Kiến trúc tổng thể Lambda 5 tầng](docs/images/architecture_lambda.png)

> Luồng clickstream đi **trực tiếp** từ Apache Kafka vào Speed Layer (`Spark Structured Streaming`), sau đó tách làm 3 đầu ra: (1) cập nhật `upsert` vào tầng Serving, (2) lưu trữ dài hạn ngược lên **HDFS Partitioned Parquet** (đã khử trùng lặp), và (3) chuyển sự kiện lỗi sang **`quarantine_records` (DLQ)**.

### 2. Sơ đồ Triển khai 9 Container Docker Compose

![Triển khai cụm 9 container Docker Compose](docs/images/architecture_docker.png)

| Tầng | Dịch vụ (`docker-compose.yml`) | Cổng chính |
| :--- | :--- | :--- |
| **1. Ingestion** | `zookeeper`, `kafka-service`, `event-generator-service` | `2181`, `9092 / 29092` |
| **2. Storage** | `hdfs-namenode-service`, `hdfs-datanode-service` | `9870` (UI), `9000` (RPC), `9864` |
| **3. Processing** | `spark-master-service`, `spark-worker-service` (4C / 4 GB) | `8080` (UI), `7077`, `4040`, `8081` |
| **4. Serving** | `postgresql-service` (`postgres:15-alpine`) | `5432` |
| **5. Visualization** | `streamlit-dashboard-service` | `8501` |

---

## 📚 III. Tài Liệu, Báo Cáo & Slide Bảo Vệ

| Loại tài liệu | Tệp tin | Mô tả |
| :--- | :--- | :--- |
| **Báo cáo Cuối kỳ (PDF)** | [`docs/deliverables/Bao_Cao_Cuoi_Ky_IT4931_Nhom3.pdf`](docs/deliverables/Bao_Cao_Cuoi_Ky_IT4931_Nhom3.pdf) | 25 trang A4, chuẩn trình bày SoICT — ĐHBK Hà Nội |
| **Báo cáo Cuối kỳ (Word)** | [`docs/deliverables/Bao_Cao_Cuoi_Ky_IT4931_Nhom3.docx`](docs/deliverables/Bao_Cao_Cuoi_Ky_IT4931_Nhom3.docx) | Bản chỉnh sửa được |
| **Slide Bảo vệ (PDF)** | [`docs/deliverables/Slide_Bao_Ve_Cuoi_Ky_IT4931_Nhom3.pdf`](docs/deliverables/Slide_Bao_Ve_Cuoi_Ky_IT4931_Nhom3.pdf) | 14 slide 16:9 |
| **Slide Bảo vệ (PPTX)** | [`docs/deliverables/Slide_Bao_Ve_Cuoi_Ky_IT4931_Nhom3.pptx`](docs/deliverables/Slide_Bao_Ve_Cuoi_Ky_IT4931_Nhom3.pptx) | Bản PowerPoint chỉnh sửa được |
| **Notebook Phân tích** | [`notebooks/IT4931_Ecommerce_Analysis_and_Benchmark.ipynb`](notebooks/IT4931_Ecommerce_Analysis_and_Benchmark.ipynb) | 5/5 cell code đã chạy và lưu sẵn kết quả từ DB |
| **Tài liệu Markdown** | [`BAO_CAO_CHI_TIET_DU_AN_IT4931.md`](docs/BAO_CAO_CHI_TIET_DU_AN_IT4931.md) · [`EXPERIMENTAL_REPORT.md`](docs/EXPERIMENTAL_REPORT.md) · [`ARCHITECTURE_AND_THEORY.md`](docs/ARCHITECTURE_AND_THEORY.md) | Chi tiết kỹ thuật, lý thuyết IT4931 và phân tích thực nghiệm |

---

## 🖼️ IV. Minh Họa Dashboard

Ảnh chụp thực tế độ phân giải cao (2× Retina) từ 4 màn hình Streamlit Dashboard đọc dữ liệu trực tiếp tại `data/serving_layer.db`:

| 1. Tổng quan (Overview) | 2. Phân tích Khối (Batch Analytics) |
| :---: | :---: |
| <a href="docs/images/dashboard_overview.png"><img src="docs/images/dashboard_overview_top.png" alt="Dashboard Overview" width="100%" /></a><br/><sub>6 KPI, sơ đồ Lambda, dung lượng 3 tầng HDFS · Xem thêm: <a href="docs/images/dashboard_overview_bottom.png">Veracity 7 bước &amp; DLQ</a></sub> | <a href="docs/images/dashboard_batch.png"><img src="docs/images/dashboard_batch.png" alt="Dashboard Batch Analytics" width="100%" /></a><br/><sub>Doanh thu 12 tháng, Top 10 SP, trạng thái đơn &amp; RFM K-Means</sub> |
| **3. Xử lý Luồng (Real-time Streaming)** | **4. Đối chứng Hiệu năng (SQL Benchmark)** |
| <a href="docs/images/dashboard_streaming.png"><img src="docs/images/dashboard_streaming.png" alt="Dashboard Real-time Streaming" width="100%" /></a><br/><sub>Cửa sổ trượt 1m/10s, phễu chuyển đổi &amp; Watermark 10 phút</sub> | <a href="docs/images/dashboard_benchmark.png"><img src="docs/images/dashboard_benchmark.png" alt="Dashboard Benchmark" width="100%" /></a><br/><sub>Q1–Q4 trên 3 mô hình lưu trữ &amp; thực nghiệm Row Group 32–256 MB</sub> |

---

## 🛡️ V. Xử Lý Ngoại Lệ & Trường Hợp Biên

| Tầng | Tình huống biên / Ngoại lệ đã xử lý |
| :--- | :--- |
| **Ingestion** | Đọc Kaggle CSV đa GB theo chunk (`200,000` dòng), tự loại bỏ sự kiện `view`, giữ `NULL` chuẩn thay vì tạo khóa rác, tạo catalog đồng bộ |
| **Storage ETL** | Lọc timestamp lỗi/ngoài `[2015, 2026]` trước ép kiểu, đọc JSONL từng dòng cách ly `malformed_json_line`, hoán đổi thư mục phân vùng nguyên tử có rollback |
| **Batch & MLlib** | Xử lý tập rỗng `N=0` và `0` đơn Completed, guard `KMeans` khi số khách hàng `≤ 1`, khử trùng catalog và `LEFT JOIN` giữ nguyên doanh thu sản phẩm mồ côi |
| **Streaming** | Exact boundary Watermark `600s` (nhận) / `601s` (loại), chặn future clock-skew (`+25p`) trước khi đẩy Watermark, cắt cửa sổ đuôi chưa đủ 60s, khử trùng `event_id` & tách 4 checkpoint |
| **Serving & Bench** | Giao dịch `DELETE + INSERT` bảo toàn `11/11` PK & `4/4` chỉ mục, `upsert` lũy đẳng cho luồng, Benchmark tự thích ứng nhiều năm (2019 & 2025) và đo `Bytes Read` từ Parquet Footer |

Toàn bộ được kiểm chứng tự động trong [`tests/test_pipeline.py`](tests/test_pipeline.py) và [`tests/test_edge_cases.py`](tests/test_edge_cases.py) (**25/25 PASS**, chạy tự động trên GitHub Actions CI).

---

## 🚀 VI. Khởi Chạy Nhanh

### Phương án 1 — Chạy cục bộ (khuyên dùng để xem demo nhanh)

```bash
# Cài đặt môi trường ảo (Python 3.10–3.11 nếu dùng PySpark; standalone chạy tốt cả Python 3.12+)
python3 -m venv .venv
./.venv/bin/pip install -r requirements.txt

# 1. Chạy bộ kiểm thử tự động (25/25 tests)
make test          # hoặc: ./.venv/bin/python -m unittest discover -s tests -v

# 2. Mở Dashboard ngay trên dữ liệu có sẵn (http://localhost:8501)
make dashboard     # hoặc: ./.venv/bin/python -m streamlit run src/dashboard/app.py

# 3. (Tuỳ chọn) Chạy lại toàn bộ đường ống 1.05M giao dịch + 3,650 clickstream + Benchmark
make demo          # hoặc: ./.venv/bin/python scripts/run_local_demo.py --rows 1050000 --events 3600 --force
```

### Phương án 2 — Cụm 9 container Docker Compose

```bash
# 1. Build và khởi chạy 9 dịch vụ
make docker-up     # hoặc: docker compose up -d --build

# 2. Nạp dữ liệu lên HDFS và gửi Spark Batch & Structured Streaming jobs
make docker-submit # hoặc: bash scripts/submit_spark_jobs.sh
```

| Giao diện | URL | Thông tin |
| :--- | :--- | :--- |
| **Streamlit Dashboard** | `http://localhost:8501` | 4 màn hình phân tích |
| **HDFS NameNode UI** | `http://localhost:9870` | Duyệt `/data/raw`, `/data/refined`, `/data/partitioned` |
| **Spark Master UI** | `http://localhost:8080` | Giám sát Worker & Spark jobs |
| **PostgreSQL Serving** | `localhost:5432` | `db=ecommerce_serving`, `user=postgres`, `password=postgres` |

> **Ghi chú minh bạch về môi trường Lab:** Cụm Docker chạy đơn nút (`dfs.replication=1`, `1` Kafka broker) phục vụ học tập. Ở chế độ cục bộ standalone, kế hoạch quét Benchmark được gắn nhãn `[PyArrow Local Scan — Catalyst Equivalent]` để phân biệt trung thực với kế hoạch vật lý Spark Catalyst trên cụm phân tán.

---

## 📂 VII. Cấu Trúc Thư Mục Dự Án

```text
IT4931_ecommerce-data-pipeline/
├── .github/workflows/ci.yml        # GitHub Actions CI (py_compile, YAML, 25/25 tests, DB check)
├── docker/                         # Dockerfile cho Generator, Spark 3.5.1 (kèm JARs), Dashboard
├── docker-compose.yml & hadoop.env # Cụm 9 container & cấu hình HDFS (block 128 MB, RF=1)
├── sql/init.sql                    # DDL 11 bảng (PK), 4 chỉ mục & view v_lambda_unified_sales
├── src/
│   ├── config.py                   # Cấu hình tập trung (HDFS, Kafka, Streaming, Database)
│   ├── ingestion/                  # Sinh giao dịch/clickstream & chuyển đổi Kaggle CSV theo chunk
│   ├── storage/                    # HDFS 3 tầng, Veracity 7 bước, Row Group & atomic swap
│   ├── batch/                      # Doanh thu, Top 10 SP (LEFT JOIN), RFM K-Means (k=4)
│   ├── streaming/                  # Sliding Window 1m/10s, Watermark 10m & cách ly lỗi DLQ
│   ├── benchmark/                  # Benchmark SQL Q1–Q4 (Parquet Footer metadata & Spark AQE)
│   ├── serving/                    # PostgreSQL 15 / SQLite WAL client (upsert & PK preservation)
│   └── dashboard/                  # Streamlit Dashboard 4 màn hình
├── scripts/                        # run_local_demo.py & submit_spark_jobs.sh
├── notebooks/                      # Notebook phân tích & Benchmark đã chạy sẵn 5/5 output
├── tests/                          # 25 kịch bản kiểm thử tích hợp & trường hợp biên
├── docs/
│   ├── deliverables/               # Báo cáo Cuối kỳ (.pdf/.docx) & Slide Bảo vệ (.pdf/.pptx)
│   ├── images/                     # Sơ đồ kiến trúc draw.io & ảnh chụp Dashboard Retina
│   └── *.md                        # Báo cáo chi tiết, chuyên khảo lý thuyết & thực nghiệm
├── data/serving_layer.db           # Cơ sở dữ liệu phục vụ đã tính sẵn để mở Dashboard ngay
├── Makefile                        # Lệnh tắt: test, demo, dashboard, docker-up/submit/down
└── LICENSE                         # MIT License
```

---

## 👥 VIII. Nhóm Thực Hiện

| STT | Họ và Tên | MSSV | Phân hệ phụ trách chính | Hoàn thành &amp; Đóng góp |
| :---: | :--- | :---: | :--- | :---: |
| 1 | **Phạm Văn Quyết** | `202416331` | Hạ tầng Docker Compose, Kafka Ingestion & Event Generator (`src/ingestion/`, `src/config.py`) | Hoàn thành trọn vẹn (**25%**) |
| 2 | **Vũ Việt Tiến** | `202416362` | Lưu trữ 3 tầng HDFS/Parquet, Veracity ETL & Batch/MLlib (`src/storage/`, `src/batch/`) | Hoàn thành trọn vẹn (**25%**) |
| 3 | **Nguyễn Xuân Hồng Quân** | `202416321` | Spark Structured Streaming, Sliding Window, Watermarking & DLQ (`src/streaming/`, `scripts/submit_spark_jobs.sh`) | Hoàn thành trọn vẹn (**25%**) |
| 4 | **Đặng Minh Quân** | `202416323` | Serving Layer, SQL Benchmark, Dashboard, Kiểm thử & Báo cáo/Slide (`sql/`, `src/serving/`, `src/benchmark/`, `src/dashboard/`, `tests/`) | Hoàn thành trọn vẹn (**25%**) |
| — | **Tổng cộng** | — | **04 thành viên** | **100%** |

---

<div align="center">
  <sub>Phát triển cho học phần <b>IT4931 — Lưu trữ và Xử lý Dữ liệu Lớn</b>, Trường CNTT&amp;TT (SoICT), Đại học Bách Khoa Hà Nội · Giấy phép <a href="LICENSE">MIT</a></sub>
</div>
