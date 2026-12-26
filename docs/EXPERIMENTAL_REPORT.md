# 📊 BÁO CÁO KẾT QUẢ THỰC NGHIỆM HỆ THỐNG ĐƯỜNG ỐNG DỮ LIỆU THƯƠNG MẠI ĐIỆN TỬ THỜI GIAN THỰC

- **Trường:** Đại học Bách Khoa Hà Nội — Trường Công nghệ Thông tin và Truyền thông (SoICT)
- **Học phần:** IT4931 — Lưu trữ và Xử lý Dữ liệu Lớn
- **Giảng viên hướng dẫn:** TS. Vũ Tuyết Trinh
- **Nhóm thực hiện:** Nhóm 3
  - Phạm Văn Quyết — `202416331`
  - Vũ Việt Tiến — `202416362`
  - Nguyễn Xuân Hồng Quân — `202416321`
  - Đặng Minh Quân — `202416323`

> **Đồng bộ số liệu:** Toàn bộ con số dưới đây được trích xuất trực tiếp từ `data/serving_layer.db` sau lần chạy `scripts/run_local_demo.py --rows 1050000 --events 3600` ngày `26/12/2026` (chế độ cục bộ PyArrow/Pandas/SQLite; số đo trên cụm Docker/Spark cần thực thi lại qua `scripts/submit_spark_jobs.sh` khi bật Docker daemon).

---

## I. TỔNG QUAN MÔI TRƯỜNG & DỮ LIỆU THỰC NGHIỆM

Hệ thống được triển khai theo mô hình **Lambda Architecture** gồm 4 khối cốt lõi (Thu thập & Lưu trữ HDFS/Parquet, Xử lý Khối bằng Spark SQL/MLlib, Xử lý Luồng bằng Kafka & Spark Structured Streaming, và Tầng Phục vụ/Trực quan hóa bằng PostgreSQL/SQLite & Streamlit).

### 1. Tập dữ liệu sử dụng trong thực nghiệm
1. **Dữ liệu Lịch sử (Batch Dataset):**
   - Quy mô: **1,050,000 bản ghi giao dịch** (`transactions.csv`, dung lượng **94.48 MB**) liên kết với bảng danh mục **2,000 sản phẩm** (`products_catalog.csv`) và **85,000 khách hàng**.
   - Cấu trúc trường: `Order_ID`, `Customer_ID`, `Product_ID`, `Price`, `Category`, `Order_Status`, `Timestamp` (kèm thuộc tính danh mục: `Product_Name`, `Brand`, `Base_Cost`, `Supplier_Region`).
   - Dữ liệu bẩn/biên có kiểm soát (`1.2%`): thiếu/rỗng khóa chính, `Timestamp` sai định dạng hoặc năm tương lai `2099`, `Price` âm / bằng `0` / `NaN`, `Order_Status` ngoài enum hợp lệ, `Category` rỗng/whitespace, và `Order_ID` trùng có xung đột giá & trạng thái.
2. **Dữ liệu Luồng Thời gian thực (Streaming Clickstream):**
   - Quy mô: **3,650 sự kiện** (`3,600` sự kiện chuẩn kèm `6%` trễ có phủ đúng biên `delay == 600s` và `601s` + `50` sự kiện biên/ngoại lệ: `30` poison pill, `10` future clock-skew `+25 phút`, `10` trùng `event_id`).
   - Cấu trúc trường: `event_id`, `user_id`, `product_id`, `event_type` (`view`, `cart`, `remove_from_cart`, `purchase`), `session_id`, `timestamp`, `category`, `price`, `is_late`, `delay_seconds`.

---

## II. KẾT QUẢ TIỀN XỬ LÝ DỮ LIỆU & TỐI ƯU LƯU TRỮ HDFS / PARQUET (CORE 1)

### 1. Kiểm định Độ tin cậy Dữ liệu (Veracity — Waterfall Làm sạch Raw → Refined)
Mỗi dòng `clean_records_retained` thể hiện đúng số bản ghi còn sống sót sau bước kiểm tra tương ứng; các mẫu bản ghi bị loại/gắn cờ được lưu vào bảng `quarantine_records` (600 mẫu):

| Kiểm tra Chất lượng (Check Name) | Tổng Thô | Lỗi / Gắn cờ | Giữ lại sau bước | Tỷ lệ (%) | Phương pháp xử lý |
|---|---:|---:|---:|---:|---|
| **Missing Required Keys Filter** | `1,050,000` | `315` | `1,049,685` | `0.030%` | Cách ly dòng NULL/rỗng `Order_ID`, `Customer_ID`, `Product_ID` |
| **Invalid/Out-of-Range Timestamp Filter** | `1,050,000` | `630` | `1,049,055` | `0.060%` | Loại timestamp lỗi định dạng hoặc năm ngoài `[2015, 2026]` |
| **Invalid/Negative/Outlier Price Filter** | `1,050,000` | `3,780` | `1,045,275` | `0.360%` | Loại `Price` NULL, `NaN`, `Inf`, `<= 0`, hoặc `> 100,000` |
| **Invalid Order_Status Enum Filter** | `1,050,000` | `315` | `1,044,960` | `0.030%` | Cách ly giá trị ngoài 5 enum `Order_Status` hợp lệ |
| **Missing Category Imputation (Catalog)** | `1,050,000` | `3,780` | `1,044,960` | `0.360%` | Tra cứu `products_catalog` theo `Product_ID` (fallback: `'uncategorized'`) |
| **Orphan Product_ID Flag (Audit)** | `1,050,000` | `0` | `1,044,960` | `0.000%` | Giữ lại để kiểm toán doanh thu; bảo toàn qua `LEFT JOIN` ở Top 10 |
| **Duplicate Order_ID Deduplication** | `1,050,000` | `3,757` | **`1,041,203`** | `0.358%` | Khử trùng tất định: ưu tiên trạng thái cuối (`Refunded > Returned > Cancelled > Completed > Processing`), sau đó `event_ts` mới nhất |

### 2. Đối chiếu Dung lượng Lưu trữ & Tỷ lệ Nén giữa 3 Tầng HDFS
Trên nền tảng lưu trữ với `dfs.blocksize = 128 MB` và `dfs.replication = 1`:

| Tầng Lưu Trữ | Định Dạng | Nén | Chiến Lược Phân Vùng | Dung Lượng (MB) | Tỷ Lệ Nén | Số Tệp | TB/Tệp (MB) |
|---|---|---|---|---:|---:|---:|---:|
| **1. Raw Data Layer (Baseline)** | CSV (Text) | `NONE` | Không phân vùng (`/data/raw/transactions_csv`) | **94.48 MB** | `1.00×` | `1` | `94.48 MB` |
| **2. Refined Data Layer** | Apache Parquet | `SNAPPY` + Dictionary | Không phân vùng (`/data/refined/...`) | **27.05 MB** | **`3.49×`** | `1` | `27.05 MB` |
| **3. Partitioned Data Layer** | Apache Parquet | `SNAPPY` + Dictionary | Phân vùng `year=/month=/` (`/data/partitioned/...`) | **32.30 MB** | **`2.92×`** | `12` | `2.69 MB` |

> **Nhận xét học thuật (Note 3 — HDFS & Parquet):**
> - **Parquet + Snappy + Dictionary + Sort-on-Write** giảm dung lượng từ **94.48 MB** xuống **27.05 MB** (tiết kiệm **71.4%** dung lượng đĩa).
> - Bản phân vùng lớn hơn bản không phân vùng `5.25 MB` do mỗi trong 12 tệp tháng mang Footer Metadata & Dictionary riêng — đổi lại khả năng **Partition Pruning** khi lọc theo thời gian.

### 3. Thực nghiệm Ảnh hưởng của Kích thước Row Group (`parquet.block.size`)
Dung lượng quét (`scan_volume_mb`) được đo **trực tiếp từ Parquet Footer Column Chunk metadata** (`total_compressed_size`) sau khi áp dụng Column Projection (`Category`, `Price`, `Order_Status`) và bộ lọc `Price > 500 AND Order_Status == 'Completed'` (đã qua 1 lần warm-up + trung bình 3 lần đo):

| Mục tiêu Row Group | Thời Gian Ghi (s) | Dung Lượng (MB) | Truy Vấn TB (s) | Quét Metadata (MB) | Đỉnh RAM (MB) | Ghi chú thực tế (Row Groups quét) |
|---:|---:|---:|---:|---:|---:|---|
| **32 MB** | `0.240s` | `27.12 MB` | **`0.0079s`** | `4.513 MB` | `1,255.23 MB` | Tập 27.1 MB < 32 MB; thực tế `5/5` RGs |
| **64 MB** | `0.223s` | `26.76 MB` | `0.0093s` | `4.291 MB` | `1,361.48 MB` | Tập 26.8 MB < 64 MB; thực tế `3/3` RGs |
| **128 MB** | `0.214s` | `26.65 MB` | `0.0142s` | `4.243 MB` | `1,432.06 MB` | Tập 26.6 MB < 128 MB; thực tế `2/2` RGs |
| **256 MB** | `0.204s` | **`26.37 MB`** | `0.0138s` | **`4.137 MB`** | `1,456.08 MB` | Tập 26.4 MB < 256 MB; thực tế `1/1` RGs |

---

## III. KẾT QUẢ PHÂN TÍCH TẦNG XỬ LÝ KHỐI — BATCH LAYER (CORE 2)

### 1. Phân bố Trạng thái Đơn hàng (`batch_order_status_summary`)
Trên tổng số **1,041,203 giao dịch sạch**:
- **Completed:** `791,180` đơn (`75.99%`) — Tổng giá trị thực thu: **`$491,080,749.92`**
- **Cancelled:** `93,684` đơn (`9.00%`) — `$58,208,631.27`
- **Processing:** `83,256` đơn (`8.00%`) — `$51,981,841.38`
- **Returned:** `41,612` đơn (`4.00%`) — `$25,676,103.61`
- **Refunded:** `31,471` đơn (`3.02%`) — `$19,517,007.50`

### 2. Top 10 Sản phẩm Bán chạy nhất (`batch_top_products` — `LEFT JOIN` + tie-breaker `Product_ID`)
| Hạng | Mã SP | Tên Sản Phẩm | Thương Hiệu | Danh Mục | Số Lượng | Doanh Thu ($) | Giá TB ($) | Biên LN (%) |
|---:|---|---|---|---|---:|---:|---:|---:|
| **1** | `PROD_00002` | HP Notebook Series-101 | HP | `computers.notebook` | `29,746` | **`$29,485,983.52`** | `$991.26` | `28.71%` |
| **2** | `PROD_00010` | ASUS Notebook Series-109 | ASUS | `computers.notebook` | `7,610` | **`$19,074,017.28`** | `$2,506.44` | `21.54%` |
| **3** | `PROD_00011` | Samsung Tv Series-110 | Samsung | `electronics.video.tv` | `6,964` | **`$10,332,529.34`** | `$1,483.71` | `25.25%` |
| **4** | `PROD_00018` | Xiaomi Smartphone Series-117 | Xiaomi | `electronics.smartphone` | `4,585` | `$6,251,693.23` | `$1,363.51` | `30.22%` |
| **5** | `PROD_00015` | Dell Notebook Series-114 | Dell | `computers.notebook` | `5,229` | `$6,039,681.02` | `$1,155.04` | `20.03%` |
| **6** | `PROD_00001` | NewBalance Shoes Series-100 | NewBalance | `apparel.shoes` | `53,344` | `$5,626,174.95` | `$105.47` | `19.98%` |
| **7** | `PROD_00005` | Apple Smartphone Series-104 | Apple | `electronics.smartphone` | `13,690` | `$5,434,869.57` | `$397.00` | `17.81%` |
| **8** | `PROD_00013` | Hitachi Refrigerators Series-112 | Hitachi | `appliances.kitchen.refrigerators` | `6,017` | `$5,061,969.22` | `$841.28` | `25.82%` |
| **9** | `PROD_00012` | Merida Bicycle Series-111 | Merida | `sport.bicycle` | `6,509` | `$4,758,328.07` | `$731.04` | `18.50%` |
| **10** | `PROD_00041` | Lenovo Notebook Series-140 | Lenovo | `computers.notebook` | `2,272` | `$4,430,845.61` | `$1,950.20` | `28.17%` |

### 3. Phân khúc Khách hàng RFM bằng K-Means (`batch_customer_segments`, `k=4`)
| Mã Cụm | Tên Phân Khúc (RFM Tier) | Số Khách Hàng | Recency TB (Ngày) | Frequency TB (Đơn) | Chi Tiêu TB ($) | Tỷ Trọng DT (%) |
|---:|---|---:|---:|---:|---:|---:|
| **1** | **Champions (VIP High-Spend)** | `16,291` | `16.99` | `13.43` | **`$9,540.64`** | **`31.65%`** |
| **2** | **Loyal Customers (Frequent)** | `33,832` | `19.71` | `10.04` | `$6,170.21` | **`42.51%`** |
| **3** | **Potential / Promising Buyers** | `26,247` | `22.63` | `6.71` | `$3,530.90` | `18.87%` |
| **4** | **At-Risk / Hibernating Users** | `8,617` | `97.65` | `6.58` | `$3,972.14` | `6.97%` |

---

## IV. KẾT QUẢ XỬ LÝ LUỒNG THỜI GIAN THỰC — SPEED LAYER (CORE 3)

Thực nghiệm trên **3,650 sự kiện Clickstream** (3,600 chuẩn + 50 biên/ngoại lệ) với:
- **Sliding Window:** Độ dài `1 phút (60s)`, bước trượt `10s` → **`124` cửa sổ trượt** (bao gồm cả các cửa sổ chỉ chứa sự kiện trễ bị loại để tránh hụt thống kê).
- **Dynamic Event-Time Watermark (`10 phút = 600s`):** tính trực tiếp từ `max_event_ts_seen - 10 phút` theo thứ tự đến (không dùng cờ giả `delay_seconds`):
  - **Poison pill bị chặn (`invalid event_type / negative price / bad timestamp`):** `30` sự kiện.
  - **Future clock-skew bị chặn trước khi cập nhật watermark:** `10` sự kiện.
  - **Trùng `event_id` (khử trùng retry Kafka):** `10` sự kiện.
  - **Sự kiện trễ hợp lệ được chấp nhận (`<= 600s`):** `145` sự kiện.
  - **Sự kiện trễ vượt ngưỡng watermark bị loại (duy nhất):** `73` sự kiện.

---

## V. KẾT QUẢ THỰC NGHIỆM BENCHMARK SQL (PHẦN IV ĐỀ XUẤT)

Thực thi **1 lần warm-up + 3 lần đo (lấy median)** để giảm nhiễu OS Page Cache. `Bytes Read` của Parquet được đo trực tiếp từ **Parquet Footer Column Chunk metadata** (`total_compressed_size` của đúng cột & Row Group vượt qua Predicate Pushdown / Partition Pruning), CPU được đo theo delta `cpu_times()`:

| Truy Vấn | Mô Hình Lưu Trữ | Thời Gian (s) | Bytes Read (MB) | Dòng RG Quét | CPU (%) | RAM (MB) | Tăng Tốc | Giảm I/O |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| **Q1 (Partition Pruning)** | `(1) CSV thô (Baseline)` | `0.4519s` | `94.475 MB` | `1,050,000` | `14.89%` | `1,626.56 MB` | `1.00×` | `0.00%` |
| **Q1 (Partition Pruning)** | `(2) Unpartitioned Parquet` | `0.0101s` | `2.785 MB` | `250,000` | `22.54%` | `1,627.58 MB` | `44.88×` | `97.05%` |
| **Q1 (Partition Pruning)** | `(3) Partitioned Parquet` | **`0.0064s`** | **`1.680 MB`** | **`125,561`** | `28.92%` | `1,628.11 MB` | **`70.26×`** | **`98.22%`** |
| **Q2 (Predicate Pushdown)** | `(1) CSV thô (Baseline)` | `0.4502s` | `94.475 MB` | `1,050,000` | `14.82%` | `1,634.34 MB` | `1.00×` | `0.00%` |
| **Q2 (Predicate Pushdown)** | `(2) Unpartitioned Parquet` | `0.0155s` | `11.658 MB` | `1,041,203` | `52.03%` | `1,688.25 MB` | `29.06×` | `87.66%` |
| **Q2 (Predicate Pushdown)** | `(3) Partitioned Parquet` | **`0.0125s`** | **`6.555 MB`** | **`466,799`** | `43.95%` | `1,691.88 MB` | **`35.90×`** | **`93.06%`** |
| **Q3 (Full Group By)** | `(1) CSV thô (Baseline)` | `0.4977s` | `94.475 MB` | `1,050,000` | `14.69%` | `1,802.78 MB` | `1.00×` | `0.00%` |
| **Q3 (Full Group By)** | `(2) Unpartitioned Parquet` | **`0.0327s`** | **`11.665 MB`** | `1,041,203` | `37.80%` | `1,815.53 MB` | **`15.21×`** | **`87.65%`** |
| **Q3 (Full Group By)** | `(3) Partitioned Parquet` | `0.0425s` | `14.023 MB` | `1,041,203` | `37.84%` | `1,831.77 MB` | `11.70×` | `85.16%` |
| **Q4 (Join + Q4 Filter)** | `(1) CSV thô (Baseline)` | `0.4622s` | `94.475 MB` | `1,050,000` | `14.78%` | `1,842.33 MB` | `1.00×` | `0.00%` |
| **Q4 (Join + Q4 Filter)** | `(2) Unpartitioned Parquet` | `0.0205s` | `3.706 MB` | `291,203` | `19.53%` | `1,842.56 MB` | `22.57×` | `96.08%` |
| **Q4 (Join + Q4 Filter)** | `(3) Partitioned Parquet` | **`0.0180s`** | **`3.456 MB`** | **`240,296`** | `23.98%` | `1,842.70 MB` | **`25.66×`** | **`96.34%`** |

### Phân tích nổi bật
- **Q1 & Q4 (có lọc `year`/`month`):** Partition Pruning loại bỏ 10–11 thư mục tháng không liên quan (`FilesScanned: 1/12` ở Q1, `2/12` ở Q4), giúp giảm **96.34% – 98.22% I/O** và tăng tốc **25.66× – 70.26×** so với CSV thô.
- **Q2 (lọc chọn lọc `Price > 650` & `electronics.smartphone`):** Vì dữ liệu đã được sắp xếp (*Sort-on-Write*) theo `(year, month, Category, Price)`, trong từng phân vùng tháng có các Row Group không chứa `smartphone`, nhờ đó **Partitioned Parquet** vẫn cắt bớt số dòng RG cần đọc xuống `466,799 / 1,041,203` (`6.555 MB`, **35.90×** nhanh hơn CSV).
- **Q3 (quét toàn bộ lịch sử, không lọc `year`/`month`):** **Unpartitioned Parquet** nhanh hơn (`0.0327s` vs `0.0425s`) và đọc ít byte hơn (`11.665 MB` vs `14.023 MB`) vì chỉ mở 1 tệp liên tục thay vì 12 tệp phân vùng nhỏ.

---

## VI. KIỂM CHỨNG NGOẠI LỆ, TRƯỜNG HỢP BIÊN & GIỚI HẠN HỆ THỐNG

### 1. Các nhóm ngoại lệ & trường hợp biên đã được gia cố và kiểm thử tự động (`tests/test_edge_cases.py`, 11/11 PASS)
1. **Tầng Thu thập / Nạp Kaggle (`historical_data_loader.py`):**
   - Đọc theo chunk (tránh OOM với `2019-Oct.csv` 5.3 GB); loại bỏ mặc định sự kiện `view` (không bao giờ gán thành đơn `Completed`); giữ nguyên `NULL`/`NaN` cho `category_code`, `price`, `event_time` lỗi thay vì bịa dữ liệu; tự tạo thư mục đích.
2. **Tầng Lưu trữ & Veracity ETL (`hdfs_storage_manager.py`):**
   - Lọc `NaT` và năm ngoài `[2015, 2026]` trước khi ép `int32` (xóa lỗi `IntCastingNaNError`); xử lý hậu tố `" UTC"`; chặn `Price = 0`, âm, `NaN`, `Inf`, ngoại lai; kiểm tra enum `Order_Status` & khóa bắt buộc.
   - Tra cứu `Category` khuyết từ `products_catalog` (fallback `'uncategorized'`, bỏ gán cứng `'electronics.smartphone'`).
   - Khử trùng `Order_ID` tất định theo `(độ ưu tiên Order_Status DESC, event_ts DESC)`.
   - Ghi đè phân vùng **nguyên tử** (`_atomic_replace_directory` có rollback khi lỗi giữa chừng).
   - Lưu mẫu bản ghi lỗi/bị thay thế vào bảng `quarantine_records`.
3. **Tầng Batch & MLlib (`batch_processor.py`):**
   - Chịu được tập rỗng (`N=0`), `0` đơn `Completed`, `< 4` khách hàng, đặc trưng RFM phương sai `0`, `LEFT JOIN` nhất quán giữa Spark SQL và local để giữ `Product_ID` mồ côi, tie-breaker `Product_ID` cho Top 10, `COALESCE`/`NULLIF` tránh chia `0`.
   - Bổ sung entrypoint cụm Spark thật: `src/batch/run_spark_batch_job.py` và sửa `scripts/submit_spark_jobs.sh`.
4. **Tầng Speed & Watermarking (`stream_processor.py`):**
   - Khử trùng `event_id` trên cả Spark và local; chặn poison pill & đưa vào `quarantine_records`.
   - Chặn **future clock-skew** trước khi cập nhật watermark; watermark động `max_event_ts_seen - 10 phút` (chấp nhận đúng biên `600s`, loại `601s`).
   - Chịu được luồng rỗng `[]`, toàn bộ là poison pill hoặc toàn bộ quá hạn; vẫn ghi nhận cửa sổ chỉ chứa sự kiện trễ bị loại; đặt `conversion_rate_pct = 0.0` khi `view_count == 0`.
   - Trên Spark Structured Streaming: thêm `maxOffsetsPerTrigger`, `startingOffsets="earliest"`, `checkpointLocation` riêng cho `serving_query`/`hdfs_query`/`quarantine_query`, **idempotent upsert**, và giám sát mọi stream qua `awaitAnyTermination()` + `query.exception()`.
5. **Tầng Phục vụ & Benchmark (`db_client.py`, `sql_benchmark.py`, `sql/init.sql`):**
   - `write_dataframe(..., if_exists="replace")` dùng `DELETE + INSERT` trong 1 transaction, **giữ nguyên toàn bộ `PRIMARY KEY` và `INDEX`**.
   - Bổ sung `upsert_dataframe` (`ON CONFLICT DO UPDATE`), view hợp nhất `v_lambda_unified_sales`, cờ `REQUIRE_POSTGRES=true` trong Docker để tránh *split-brain* âm thầm sang SQLite.
   - Benchmark tự nhận diện năm/tháng dữ liệu thực (chạy được trên Kaggle `2019-Oct` lẫn tập `2025`), bỏ toàn bộ số hardcode ở nhánh Spark.

### 2. Giới hạn môi trường lab (cần nêu minh bạch khi phản biện)
- **Single-node Docker Lab:** 1 Zookeeper, 1 Kafka Broker (`RF=1` → `acks=all` chưa có ISR failover đa node), 1 HDFS NameNode (SPOF) + 1 DataNode (`dfs.replication=1`), `dfs.permissions.enabled=false`, Spark RPC tắt mã hóa/SSL.
- **Bài toán Small Files:** Khi ghi streaming mỗi 30s phân vùng `year=/month=/event_type=/`, cần job compaction định kỳ trong môi trường production để tránh đầy RAM NameNode.
- **Tài liệu PDF cũ:** `bao_cao_IT4931_nhom3_Hientai.pdf` là bản chụp ngày `18/11/2026` trước khi vá lỗi; nhóm cần xuất lại slide theo số liệu đã đồng bộ ở báo cáo này.
