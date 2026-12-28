# 📊 BÁO CÁO KẾT QUẢ THỰC NGHIỆM HỆ THỐNG ĐƯỜNG ỐNG DỮ LIỆU THƯƠNG MẠI ĐIỆN TỬ THỜI GIAN THỰC

- **Trường:** Đại học Bách Khoa Hà Nội — Trường Công nghệ Thông tin và Truyền thông (SoICT)
- **Học phần:** IT4931 — Lưu trữ và Xử lý Dữ liệu Lớn
- **Giảng viên hướng dẫn:** TS. Vũ Tuyết Trinh
- **Nhóm thực hiện:** Nhóm 3
  - Phạm Văn Quyết — `202416331`
  - Vũ Việt Tiến — `202416362`
  - Nguyễn Xuân Hồng Quân — `202416321`
  - Đặng Minh Quân — `202416323`

> **Đồng bộ số liệu:** Toàn bộ con số dưới đây được trích xuất trực tiếp từ `data/serving_layer.db` sau lần chạy `scripts/run_local_demo.py --rows 1050000 --events 3600 --force` ngày `27/12/2026` (chế độ cục bộ PyArrow/Pandas/SQLite với **Row Group đồng nhất `100,000` dòng** cho cả Unpartitioned và Partitioned Parquet; số đo trên cụm Docker/Spark cần thực thi lại qua `scripts/submit_spark_jobs.sh` khi bật Docker daemon).

---

## I. TỔNG QUAN MÔI TRƯỜNG & DỮ LIỆU THỰC NGHIỆM

Hệ thống được triển khai theo mô hình **Lambda Architecture** gồm 4 khối cốt lõi (Thu thập & Lưu trữ HDFS/Parquet, Xử lý Khối bằng Spark SQL/MLlib, Xử lý Luồng bằng Kafka & Spark Structured Streaming, và Tầng Phục vụ/Trực quan hóa bằng PostgreSQL/SQLite & Streamlit).

### 1. Tập dữ liệu sử dụng trong thực nghiệm
1. **Dữ liệu Lịch sử (Batch Dataset):**
   - Quy mô: **1,050,000 bản ghi giao dịch** (`transactions.csv`, dung lượng **94.48 MB**) liên kết với bảng danh mục **2,000 sản phẩm** (`products_catalog.csv`) và **85,000 khách hàng** (trong đó **84,987** khách hàng có ít nhất 1 đơn `Completed` được đưa vào phân cụm RFM; 13 khách hàng còn lại không có đơn hoàn tất).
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
Trên nền tảng lưu trữ với `dfs.blocksize = 128 MB`, `dfs.replication = 1`, và **Row Group đồng nhất `100,000` dòng** ở cả 2 tầng Parquet:

| Tầng Lưu Trữ | Định Dạng | Nén | Chiến Lược Phân Vùng | Dung Lượng (MB) | Tỷ Lệ Nén | Số Tệp | TB/Tệp (MB) |
|---|---|---|---|---:|---:|---:|---:|
| **1. Raw Data Layer (Baseline)** | CSV (Text) | `NONE` | Không phân vùng (`/data/raw/transactions_csv`) | **94.48 MB** | `1.00×` | `1` | `94.48 MB` |
| **2. Refined Data Layer** | Apache Parquet | `SNAPPY` + Dictionary | Không phân vùng (`/data/refined/...`) | **29.13 MB** | **`3.24×`** | `1` | `29.13 MB` |
| **3. Partitioned Data Layer** | Apache Parquet | `SNAPPY` + Dictionary | Phân vùng `year=/month=/` (`/data/partitioned/...`) | **29.67 MB** | **`3.18×`** | `12` | `2.47 MB` |

> **Nhận xét học thuật (Note 3 — HDFS & Parquet):**
> - **Parquet + Snappy + Dictionary + Sort-on-Write** giảm dung lượng từ **94.48 MB** xuống **29.13 MB** (tiết kiệm **69.2%** dung lượng đĩa).
> - Bản phân vùng lớn hơn bản không phân vùng `0.54 MB` do mỗi trong 12 tệp tháng mang Footer Metadata & Dictionary riêng — đổi lại khả năng **Partition Pruning** khi lọc theo thời gian.

### 3. Thực nghiệm Ảnh hưởng của Kích thước Row Group (`parquet.block.size`)
Dung lượng quét (`scan_volume_mb`) được đo **trực tiếp từ Parquet Footer Column Chunk metadata** (`total_compressed_size`) sau khi áp dụng Column Projection (`Category`, `Price`, `Order_Status`) và bộ lọc `Price > 500 AND Order_Status == 'Completed'` (đã qua 1 lần warm-up + trung bình 3 lần đo):

| Mục tiêu Row Group | Thời Gian Ghi (s) | Dung Lượng (MB) | Truy Vấn TB (s) | Quét Metadata (MB) | Đỉnh RAM (MB) | Ghi chú thực tế (Row Groups quét) |
|---:|---:|---:|---:|---:|---:|---|
| **32 MB** | `0.278s` | `27.12 MB` | **`0.0101s`** | `4.513 MB` | `1,334.59 MB` | Tập 27.1 MB < 32 MB; thực tế `5/5` RGs |
| **64 MB** | `0.257s` | `26.76 MB` | `0.0121s` | `4.291 MB` | `1,414.64 MB` | Tập 26.8 MB < 64 MB; thực tế `3/3` RGs |
| **128 MB** | `0.240s` | `26.65 MB` | `0.0217s` | `4.243 MB` | `1,494.95 MB` | Tập 26.6 MB < 128 MB; thực tế `2/2` RGs |
| **256 MB** | `0.227s` | **`26.37 MB`** | `0.0164s` | **`4.137 MB`** | `1,517.17 MB` | Tập 26.4 MB < 256 MB; thực tế `1/1` RGs |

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
- **Sliding Window:** Độ dài `1 phút (60s)`, bước trượt `10s` → **`122` cửa sổ trượt** (loại bỏ cửa sổ đuôi dở dang `w_end > max_accepted_ts` để cửa sổ mới nhất phản ánh trọn vẹn 60s, vẫn giữ lại các cửa sổ chỉ chứa sự kiện trễ bị loại để tránh hụt thống kê; tổng `1,623` dòng trong `streaming_category_metrics`).
- **Dynamic Event-Time Watermark (`10 phút = 600s`):** tính trực tiếp từ `max_event_ts_seen - 10 phút` theo thứ tự đến (không dùng cờ giả `delay_seconds`):
  - **Poison pill bị chặn (`invalid event_type / negative price / bad timestamp`):** `30` sự kiện.
  - **Future clock-skew bị chặn trước khi cập nhật watermark:** `10` sự kiện.
  - **Trùng `event_id` (khử trùng retry Kafka):** `10` sự kiện.
  - **Sự kiện trễ hợp lệ được chấp nhận (`<= 600s`):** `174` sự kiện duy nhất (`1,044` lượt cộng dồn trên cửa sổ trượt).
  - **Sự kiện trễ vượt ngưỡng watermark bị loại:** `59` sự kiện duy nhất (`354` lượt trên `66` cửa sổ).
- **Cửa sổ hoàn chỉnh mới nhất (`v_lambda_unified_sales` — Speed Layer):** `2026-12-27 03:04:20 → 03:05:20` ghi nhận `566` sự kiện, `530` người dùng, `540` phiên, `52` lượt mua, doanh số **`$61,538.24`** (`13.23%` chuyển đổi).

---

## V. KẾT QUẢ THỰC NGHIỆM BENCHMARK SQL (PHẦN IV ĐỀ XUẤT)

Thực thi **1 lần warm-up + 3 lần đo (lấy median)** để giảm nhiễu OS Page Cache trên chế độ cục bộ (`[PyArrow Local Scan — Catalyst Equivalent]`). **Cả Unpartitioned và Partitioned Parquet đều dùng Row Group đồng nhất `100,000` dòng** để đảm bảo so sánh công bằng (*apples-to-apples*). `Bytes Read` của Parquet được đo trực tiếp từ **Parquet Footer Column Chunk metadata** (`total_compressed_size` của đúng cột & Row Group vượt qua Predicate Pushdown / Partition Pruning), CPU được đo theo delta `cpu_times()`:

| Truy Vấn | Mô Hình Lưu Trữ | Thời Gian (s) | Bytes Read (MB) | Dòng RG Quét | CPU (%) | RAM (MB) | Tăng Tốc | Giảm I/O |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| **Q1 (Partition Pruning)** | `(1) CSV thô (Baseline)` | `0.4887s` | `94.475 MB` | `1,050,000` | `14.83%` | `1,724.55 MB` | `1.00×` | `0.00%` |
| **Q1 (Partition Pruning)** | `(2) Unpartitioned Parquet` | `0.0100s` | `2.477 MB` | `200,000` | `25.58%` | `1,731.84 MB` | `49.07×` | `97.38%` |
| **Q1 (Partition Pruning)** | `(3) Partitioned Parquet` | **`0.0088s`** | **`1.540 MB`** | **`125,561`** | `18.30%` | `1,732.00 MB` | **`55.24×`** | **`98.37%`** |
| **Q2 (Predicate Pushdown)** | `(1) CSV thô (Baseline)` | `0.4778s` | `94.475 MB` | `1,050,000` | `14.85%` | `1,744.89 MB` | `1.00×` | `0.00%` |
| **Q2 (Predicate Pushdown)** | `(2) Unpartitioned Parquet` | **`0.0188s`** | **`13.048 MB`** | `1,041,203` | `47.85%` | `1,769.20 MB` | **`25.37×`** | **`86.19%`** |
| **Q2 (Predicate Pushdown)** | `(3) Partitioned Parquet` | `0.0190s` | `13.211 MB` | `1,032,239` | `50.80%` | `1,778.84 MB` | `25.10×` | `86.02%` |
| **Q3 (Full Group By)** | `(1) CSV thô (Baseline)` | `0.5334s` | `94.475 MB` | `1,050,000` | `14.56%` | `1,850.77 MB` | `1.00×` | `0.00%` |
| **Q3 (Full Group By)** | `(2) Unpartitioned Parquet` | **`0.0382s`** | **`13.055 MB`** | `1,041,203` | `37.41%` | `1,860.78 MB` | **`13.97×`** | **`86.18%`** |
| **Q3 (Full Group By)** | `(3) Partitioned Parquet` | `0.0474s` | `13.338 MB` | `1,041,203` | `33.10%` | `1,865.30 MB` | `11.24×` | `85.88%` |
| **Q4 (Join + Q4 Filter)** | `(1) CSV thô (Baseline)` | `0.4935s` | `94.475 MB` | `1,050,000` | `14.63%` | `1,871.06 MB` | `1.00×` | `0.00%` |
| **Q4 (Join + Q4 Filter)** | `(2) Unpartitioned Parquet` | **`0.0201s`** | `3.324 MB` | `241,203` | `20.39%` | `1,871.61 MB` | **`24.50×`** | `96.48%` |
| **Q4 (Join + Q4 Filter)** | `(3) Partitioned Parquet` | `0.0209s` | **`3.222 MB`** | **`240,296`** | `19.80%` | `1,870.08 MB` | `23.63×` | **`96.59%`** |

### Phân tích nổi bật
- **Q1 (lọc `year=2025, month=11`):** Partition Pruning loại bỏ `11/12` thư mục tháng (`FilesScanned: 1/12`, `RowGroupsScanned: 2/2`), giảm **`98.37%` I/O** (`1.540 MB` vs `94.475 MB`) và đạt tốc độ **`55.24×`** nhanh hơn CSV thô (và đọc ít hơn `37.8%` byte so với Unpartitioned `2.477 MB`).
- **Q2 (lọc chọn lọc `Price > 650` & `electronics.smartphone`, không lọc `year/month`):** Khi chuẩn hóa cùng kích thước Row Group `100,000` dòng, **Unpartitioned và Partitioned Parquet đạt hiệu năng ngang nhau** (`0.0188s / 13.048 MB` vs `0.0190s / 13.211 MB`), xác nhận rằng Q2 **không hưởng lợi từ Partition Pruning** (chi phí footer 12 tệp hơi nhỉnh hơn 1 tệp đơn lẻ).
- **Q3 (quét toàn bộ lịch sử, không lọc `year`/`month`):** **Unpartitioned Parquet** nhanh hơn (`0.0382s` vs `0.0474s`) và đọc ít byte hơn (`13.055 MB` vs `13.338 MB`) vì chỉ mở 1 tệp liên tục thay vì 12 tệp phân vùng nhỏ.
- **Q4 (Join `products_catalog` + lọc Quý 4 `month IN (11, 12)`):** Partition Pruning (`FilesScanned: 2/12`) giúp **Partitioned Parquet** đọc ít byte nhất (**`3.222 MB`**, giảm **`96.59%` I/O**), trong khi thời gian thực thi ngang ngửa Unpartitioned (`0.0209s` vs `0.0201s`) vì chi phí JOIN & Group By ở tầng Python/Pandas chiếm tỷ trọng lớn ở quy mô ~240k dòng.

---

## VI. KIỂM CHỨNG NGOẠI LỆ, TRƯỜNG HỢP BIÊN & GIỚI HẠN HỆ THỐNG

### 1. Các nhóm ngoại lệ & trường hợp biên đã được gia cố và kiểm thử tự động (`tests/test_edge_cases.py` + `tests/test_pipeline.py`, **25/25 PASS**)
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
   - **Chống mất dòng do logic 3-giá-trị `NULL` trong SQL (Spark Streaming):** Bọc điều kiện lọc nhánh cách ly trong `~F.coalesce(valid_cond, F.lit(False))` để các sự kiện có trường `NULL` không bao giờ bị rơi âm thầm khỏi Dead-Letter / Quarantine sink.
   - Chặn **future clock-skew** trước khi cập nhật watermark; watermark động `max_event_ts_seen - 10 phút` (chấp nhận đúng biên `600s`, loại `601s`).
   - **Sinh cửa sổ theo sự kiện (*Event-Driven Windowing*):** Bản cục bộ tính thẳng tập cửa sổ phủ từng sự kiện hợp lệ/trễ thay vì sinh chuỗi `pd.date_range` dày đặc giữa `min_ts..max_ts`, triệt tiêu hoàn toàn nguy cơ OOM/treo khi xuất hiện sự kiện cũ từ `1970-01-01` (kiểm chứng `< 1s`).
   - **Loại cửa sổ đuôi dở dang (*Trailing Partial Window Exclusion*):** Tự động loại các cửa sổ đuôi có `w_end > max_accepted_ts` khi tồn tại cửa sổ 60s đầy đủ, giúp cửa sổ mới nhất trong `v_lambda_unified_sales` phản ánh trọn vẹn lưu lượng 1 phút (không tụt về 0), đồng thời vẫn giữ nguyên các cửa sổ chỉ chứa sự kiện trễ bị loại.
   - Chịu được luồng rỗng `[]`, toàn bộ là poison pill hoặc toàn bộ quá hạn; đặt `conversion_rate_pct = 0.0` khi `view_count == 0`.
   - Trên Spark Structured Streaming: thêm `maxOffsetsPerTrigger`, `startingOffsets="earliest"`, `checkpointLocation` riêng cho cả 4 query (`serving_query`/`category_query`/`hdfs_query`/`quarantine_query`), **idempotent upsert**, `dropDuplicatesWithinWatermark` trên nhánh `append` ghi HDFS, và giám sát mọi stream qua `awaitAnyTermination()` + `query.exception()`.
5. **Tầng Phục vụ & Benchmark (`db_client.py`, `sql_benchmark.py`, `sql/init.sql`):**
   - `write_dataframe(..., if_exists="replace")` dùng `DELETE + INSERT` trong 1 transaction, **giữ nguyên toàn bộ `PRIMARY KEY` và `INDEX`**.
   - Bổ sung `upsert_dataframe` (`ON CONFLICT DO UPDATE`) kèm chuẩn hóa `_normalize_sql_value()` cho **`pd.Timestamp`**, `datetime` và `np.datetime64` (tránh lỗi binding trên `psycopg2` và `sqlite3`), view hợp nhất `v_lambda_unified_sales`, cờ `REQUIRE_POSTGRES=true` trong Docker để tránh *split-brain* âm thầm sang SQLite.
   - **Bảo toàn bất biến file SQLite khi mở đọc (*Read-Only WAL Safety*):** `PRAGMA journal_mode=WAL` chỉ được kích hoạt trên đường dẫn ghi (`write=True`) kết hợp kiểm tra `_schema_complete()` trước khi chạy DDL, đảm bảo mở đọc trên Dashboard/Notebook không bao giờ làm thay đổi byte hay SHA256 của `data/serving_layer.db`.
   - Benchmark tự nhận diện năm/tháng dữ liệu thực (chạy được trên Kaggle `2019-Oct` lẫn tập `2025`), bỏ toàn bộ số hardcode ở nhánh Spark và mở gói `AdaptiveSparkPlanExec.finalPhysicalPlan()` / `QueryStageExec.plan()` để đọc chính xác `filesSize` & `numOutputRows`.
6. **Tầng Trực quan hóa & Hạ tầng Docker (`ui.py`, `app.py`, `.dockerignore`, `docker/Dockerfile.spark`):**
   - **Chống XSS trong bảng HTML tương tác (`ui.table_html`):** Hàm `_safe_script_json()` mã hóa toàn bộ `<`, `>`, `&` thành `\u003c`, `\u003e`, `\u0026` kết hợp `esc()` trước khi nhúng dữ liệu vào khối `<script>`, chặn hoàn toàn tấn công thoát thẻ `</script>` / `<img onerror=...>` từ dữ liệu thô (`quarantine_records` hoặc tên sản phẩm).
   - **Gia cố đóng gói Docker:** Bổ sung `.dockerignore` loại trừ >5.4 GB tập dữ liệu cục bộ, `.venv`, `.git` khỏi Docker build context; chuyển base image Spark sang **`bitnamilegacy/spark:3.5.1-debian-12-r7`** và **pre-bake sẵn 5 Maven JARs** (`postgresql-42.7.3.jar`, `spark-sql-kafka-0-10_2.12-3.5.1.jar`, `kafka-clients-3.4.1.jar`, `spark-token-provider-kafka-0-10_2.12-3.5.1.jar`, `commons-pool2-2.11.1.jar`) ngay trong `docker/Dockerfile.spark` để chạy `spark-submit` hoàn toàn ngoại tuyến và ổn định.

### 2. Giới hạn môi trường lab (cần nêu minh bạch khi phản biện)
- **Single-node Docker Lab:** 1 Zookeeper, 1 Kafka Broker (`RF=1` → `acks=all` chưa có ISR failover đa node), 1 HDFS NameNode (SPOF) + 1 DataNode (`dfs.replication=1`), `dfs.permissions.enabled=false`, Spark RPC tắt mã hóa/SSL.
- **Bài toán Small Files:** Khi ghi streaming mỗi 30s phân vùng `year=/month=/event_type=/`, cần job compaction định kỳ trong môi trường production để tránh đầy RAM NameNode.
- **Tài liệu PDF cũ:** `bao_cao_IT4931_nhom3_Hientai.pdf` (mtime `17/11/2026`, nội dung ghi `18/11/2026`) là bản chụp trước khi vá lỗi; nhóm cần xuất lại slide theo số liệu đã đồng bộ ở báo cáo này.
- **Cảnh báo hạ tầng:** Toàn bộ `docker-compose.yml`, `Dockerfile.spark` (`bitnamilegacy/spark:3.5.1-debian-12-r7` + Kafka/JDBC JARs), `Dockerfile.dashboard`, và `scripts/submit_spark_jobs.sh` đã được rà soát/sửa lỗi tĩnh; tuy nhiên máy phát triển hiện chưa bật Docker daemon nên cần kiểm thử thực chạy trên máy có Docker (`amd64` hoặc emulation cho `bde2020/hadoop-*`).
