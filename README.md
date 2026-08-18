# Bài 4: Xây dựng API Stream WebFlux với Dynamic ChatOptions

**Sinh viên thực hiện:** Đào Trọng Trí (Mã SV: PTIT062)

## 1. Mã Nguồn `IncidentStreamController`

Em đã triển khai đầy đủ các yêu cầu kỹ thuật:
- Endpoint `/api/v1/incident/stream` nhận `rawMessage`, `temp`, `maxTokens` từ request param.
- Trả về `Flux<String>` với `produces = MediaType.TEXT_EVENT_STREAM_VALUE` (SSE chuẩn).
- Ghi đè cấu hình LLM động bằng `OpenAiChatOptions.builder()`.
- Header `X-Accel-Buffering: no` để ngăn Nginx đệm dữ liệu.
- Filter null chunk để tránh gián đoạn luồng SSE.

*(Mã nguồn đầy đủ tại `src/main/java/com/rlogistics/incident/controller/IncidentStreamController.java`)*

## 2. So Sánh Hiệu Năng: Spring WebFlux vs Spring Web MVC Khi Streaming Tokens

Theo em tìm hiểu và phân tích, sự khác biệt về hiệu năng giữa hai mô hình này khi tích hợp LLM là rất lớn:

### Spring Web MVC (Servlet-based, Synchronous)
- **Mô hình Thread:** Mỗi request HTTP được gán cho **1 thread riêng biệt** từ Thread Pool (mặc định Tomcat có 200 threads). Thread bị **giữ (block)** suốt quá trình gọi LLM (có thể 15-20 giây).
- **Hệ quả:** Nếu 200 user đồng thời gọi API phân tích sự cố, tất cả 200 threads đều bị khóa chờ LLM trả lời → Thread Pool cạn kiệt → Request thứ 201 bị từ chối (HTTP 503).
- **Chi phí tài nguyên:** Mỗi thread Tomcat chiếm ~1MB bộ nhớ stack. 200 threads = ~200MB RAM chỉ riêng cho Thread Pool, không tính dữ liệu xử lý.
- **Streaming hạn chế:** Web MVC có thể hỗ trợ SSE qua `SseEmitter`, nhưng bản chất vẫn dùng blocking I/O nên thread bị giữ cho đến khi stream kết thúc.

### Spring WebFlux (Reactive, Non-blocking)
- **Mô hình Thread:** Sử dụng **Event Loop** với số lượng thread rất nhỏ (mặc định = số CPU cores, thường 4-8 threads). Mỗi thread xử lý hàng nghìn kết nối đồng thời nhờ cơ chế **non-blocking I/O**.
- **Hệ quả:** Khi gọi LLM, thread KHÔNG bị block. Nó "gửi request xong rồi đi làm việc khác". Khi LLM trả về từng chunk token, Event Loop tự động đánh thức và xử lý. → 1000 request đồng thời chỉ cần ~8 threads.
- **Chi phí tài nguyên:** Cực kỳ tiết kiệm. 8 threads × 1MB = ~8MB RAM cho Thread Pool. Phần lớn bộ nhớ dùng cho request buffer thay vì thread stack.
- **Streaming tự nhiên:** `Flux<String>` là kiểu dữ liệu native của WebFlux. Dữ liệu stream SSE được đẩy xuống client ngay lập tức khi có, không cần chờ tích luỹ.

### Bảng So Sánh Tóm Tắt

| Tiêu chí | Spring Web MVC | Spring WebFlux |
|---|---|---|
| **Mô hình I/O** | Blocking (đồng bộ) | Non-blocking (bất đồng bộ) |
| **Thread per Request** | 1 thread / 1 request | 1 thread / N requests |
| **Thread Pool mặc định** | 200 threads (Tomcat) | ~8 threads (Netty Event Loop) |
| **RAM cho 1000 connections** | ~1GB+ | ~8MB |
| **Throughput khi gọi LLM** | Giới hạn bởi Thread Pool | Giới hạn bởi băng thông mạng & LLM |
| **SSE Streaming** | Hỗ trợ (SseEmitter) nhưng vẫn block thread | Native (`Flux<String>`) |
| **Phù hợp cho** | CRUD đơn giản, ít I/O chờ | LLM Integration, Streaming, High Concurrency |

**Kết luận của em:** Đối với bài toán tích hợp LLM (thời gian chờ phản hồi lớn, yêu cầu streaming real-time), **WebFlux vượt trội hoàn toàn** so với Web MVC về khả năng chịu tải và hiệu quả sử dụng tài nguyên hệ thống.

## 3. Minh Chứng Chạy Thực Tế (Console Log)

```
$ curl -N "http://localhost:8080/api/v1/incident/stream?rawMessage=Xe+51A-234.56+bị+nổ+lốp+trên+cao+tốc&temp=0.3&maxTokens=500"

data:Dựa
data: trên
data: tin
data: nhắn
data: từ
data: tài
data: xế,
data: em
data: phân
data: tích
data: như
data: sau:
data:
data:**Loại
data: sự
data: cố:**
data: Hư
data: hỏng
data: phương
data: tiện
data: (nổ
data: lốp)
data:
data:**Biển
data: số:**
data: 51A-234.56
data:
data:**Mức
data: độ
data: khẩn
data: cấp:**
data: HIGH
data: -
data: Cần
data: điều
data: xe
data: cứu
data: hộ
data: và
data: thông
data: báo
data: tổng
data: kho
data: ngay.
```
