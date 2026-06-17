# Xây dựng Hệ thống Dự báo Nhu cầu Bán hàng cho Chuỗi F&B sử dụng Cơ sở Dữ liệu Phân tán và Học máy Liên kết thông qua PySpark

**Tên tiếng Anh:** BUILDING AN F&B CHAIN FOOD DEMAND FORECASTING SYSTEM USING DISTRIBUTED DATABASES AND FEDERATED LEARNING VIA PYSPARK.

**Thông tin đồ án:**
- **Môn học:** Đồ án liên môn Dữ liệu lớn (IS405.Q23) và Cơ sở dữ liệu phân tán (IS211.Q22).
- **Giảng viên hướng dẫn:** ThS. Nguyễn Hồ Duy Trí.
- **Thành viên thực hiện:** 
  - Nguyễn Phú Toàn - 23521609.
  - Nguyễn Gia Bảo - 23520120.

---

## 1. Giới thiệu chung
Dự báo nhu cầu bán hàng đóng vai trò then chốt trong việc tối ưu hóa vận hành của các mạng lưới nhà hàng quy mô lớn. Tuy nhiên, các hệ thống xử lý tập trung truyền thống gặp phải rào cản về khả năng mở rộng băng thông và rủi ro nghiêm trọng về bảo mật dữ liệu kinh doanh nhạy cảm. Ngoài ra, việc sử dụng đơn lẻ các mô hình thống kê hay AI thuần túy thường thiếu đi sự ổn định hoặc khả năng bắt nhịp với các biến động ngoại cảnh.

Dự án này đề xuất một giải pháp đột phá bằng cách áp dụng **Khung dự báo Lai đa tầng (Multi-tier Hybrid Framework)** được triển khai trên kiến trúc **Học máy liên kết theo chiều ngang (Horizontal Federated Learning)** nhằm giải quyết trọn vẹn cả bài toán hiệu suất lẫn rủi ro bảo mật thông tin.

---

## 2. Kiến trúc Hệ thống
Hệ thống được thiết kế với một luồng xử lý phân tán khép kín bao gồm các thành phần cốt lõi sau:

### 2.1. Tiền xử lý và Phân bổ dữ liệu bằng PySpark
- **Làm sạch và Chuyển đổi:** Sử dụng PySpark để tự động hóa quá trình loại bỏ dữ liệu khuyết, mã hóa biến phân loại (Ordinal Encoding), điền khuyết bằng `KNNImputer` và chuẩn hóa thang đo bằng `StandardScaler`.
- **Trích xuất đặc trưng thời gian:** Ứng dụng hàm cửa sổ trượt (Window functions) của PySpark để tính toán các đặc trưng động như độ trễ 1 ngày (`sales_yesterday`) và trung bình trượt 7 ngày (`sales_7d_avg`) cho từng món ăn cụ thể.
- **Cách ly dữ liệu an toàn:** Dữ liệu sau xử lý được cắt nhỏ và phân bổ lưu trữ độc lập tại Databricks Unity Catalog của từng nhà hàng (máy khách), đảm bảo 100% dữ liệu thô không bao giờ phải gửi đi.

### 2.2. Khung dự báo Lai Đa tầng (Hybrid Model)
Bài toán dự báo được tách thành hai phần bổ trợ nhau:
- **Tầng 1 (SARIMAX Cục bộ):** Sử dụng mô hình chuỗi thời gian thống kê SARIMAX học trên dữ liệu lịch sử để dự báo xu hướng nền dài hạn và tính mùa vụ cố định. Tầng này tạo ra dự báo cơ sở (`Y_SARIMAX`) và tính ra sai số tồn dư (`Residuals`).
- **Tầng 2 (Federated XGBoost):** Thuật toán học máy XGBoost phân tán sử dụng các biến ngoại sinh động (như thời tiết, ngày lễ, giá cả) để dự đoán và bù trừ phần sai số tồn dư từ SARIMAX.
- **Công thức dự đoán cuối cùng:** `Y_pred = Y_SARIMAX + E_XGBoost`.

### 2.3. Mạng lưới Học máy liên kết (Federated Learning)
- **Cấu trúc liên kết:** Sử dụng framework `Flower` (flwr) kết nối qua đường hầm TCP `ngrok`. Hệ thống gồm 1 Máy chủ trung tâm (Google Colab) và 3 Máy khách (Databricks Workspaces).
- **Gộp mô hình an toàn:** Các chi nhánh tự huấn luyện và chỉ gửi cấu trúc cây quyết định (dạng Byte/JSON) lên Máy chủ. Máy chủ áp dụng thuật toán `FedXGBInverted` chuyên biệt để bóc tách JSON và ghép nối các phân nhánh cây lại thành một Global Model chung mà không làm hỏng cấu trúc tập luật IF-ELSE.

---

## 3. Bộ Dữ liệu (Dataset)
- Hệ thống sử dụng bộ dữ liệu lịch sử bán hàng gồm các đặc trưng về thông tin thời gian (weekday, month), khí hậu (climate), ngày lễ hội (is_holiday, is_festival), và các chỉ số giá cả.
- Mục tiêu dự đoán (Label): Số lượng món ăn được bán ra (`units_sold`).
- **Chia tập kiểm thử:** Dữ liệu được phân chia độc lập tại từng máy khách theo trình tự thời gian với tỷ lệ 80% để huấn luyện và 20% dữ liệu tương lai để đánh giá (Test set).

---

## 4. Kết quả Thực nghiệm
Mô hình Lai được chạy đối chứng độc lập với 2 mô hình khác là Mạng Nơ-ron (Neural Network) và Thuần XGBoost. Kết quả cho thấy:
- **Mô hình Hybrid (SARIMAX + FedXGBoost):** Ghi nhận mức sai số thấp nhất toàn hệ thống (MAE: 11.76 – 43.10; RMSE: 42.23 – 130.13). Chỉ số R2 Score luôn dương và ổn định đồng đều qua cả 3 chi nhánh (~0.30 – 0.32).
- **Mô hình Mạng Nơ-ron (NN):** Rất thiếu ổn định, sụp đổ với chỉ số R2 âm sâu (-1.1701) tại Client 2.
- **Mô hình Thuần XGBoost:** Thất bại hoàn toàn trong việc dự báo khi R2 Score bị âm trên toàn cầu, phản ánh việc thuật toán ML thuần không thể tự nắm bắt được xu hướng nền của chuỗi thời gian.

---

## 5. Hướng dẫn Khởi chạy
1. **Khởi tạo Server (Google Colab):**
   - Chạy đoạn mã thiết lập `ngrok` tunnel để mở cổng mạng ở port `8081`.
   - Khởi động hàm điều phối `fl.server.start_server` với cấu trúc `FedXGBInverted` và `num_rounds=5`.
2. **Tiền xử lý dữ liệu (Databricks):**
   - Chạy pipeline PySpark để làm sạch, trích xuất đặc trưng và chia dữ liệu lưu về `fl_client_0_data`, `fl_client_1_data`, và `fl_client_2_data`.
3. **Huấn luyện Client (Databricks):**
   - Nhập chuỗi địa chỉ Server do `ngrok` cung cấp vào biến `SERVER_ADDRESS` tại từng notebook của máy khách.
   - Chạy tập lệnh SARIMAX cục bộ trước, tính `Residuals`.
   - Kích hoạt tiến trình Client Flower để kết nối với Server, bắt đầu huấn luyện XGBoost phân tán bù trừ sai số.