# BÀI 5: Thực hành Thiết kế Hệ thống Hướng Sự kiện và Xử lý Đơn hàng (Creative/Advanced)

## 1. Mô tả ý đồ thiết kế quy trình 3 bước
- **Bước 1 (Tư vấn kiến trúc - Options & Trade-offs):** Đặt AI vào vai trò System Designer để đưa ra so sánh khách quan giữa hai công nghệ Message Broker hàng đầu là Kafka và RabbitMQ. Từ đó giúp chúng ta nắm được bức tranh tổng quan về hiệu năng, khả năng mở rộng để chọn ra công nghệ phù hợp với thiết kế hệ thống e-commerce.
- **Bước 2 (Phân tích kịch bản sự cố - What-if Scenario):** Đưa ra bài toán thực tế khi một Service (Email) bị chết. Qua đó, kiểm tra khả năng lưu trữ tin nhắn của Broker, đồng thời yêu cầu AI cung cấp giải pháp xử lý trùng lặp dữ liệu (Idempotency) cực kỳ quan trọng trong Distributed System bằng cách sử dụng Redis `SETNX`.
- **Bước 3 (Sinh mã nguồn với CoT - Code Generation):** Yêu cầu AI đóng vai Senior Developer kết hợp với suy nghĩ tuần tự (Chain of Thought). Việc này đảm bảo AI không chỉ in ra code thuần túy mà phải giải thích tư duy logic từng bước tích hợp Kafka Consumer, kết hợp Idempotency Redis, và xử lý cơ chế Retry/DLQ, cung cấp một đoạn code đầy đủ các best practices về logging và clean code.

---

## 2. Nội dung 3 Prompt Thiết Kế

**Prompt Bước 1:**
> Đóng vai trò là một System Designer. Hệ thống e-commerce của tôi cần phân phối sự kiện `OrderCompletedEvent` tới nhiều dịch vụ khác nhau (gửi email, cộng điểm, báo kho đóng gói). Hãy đề xuất và so sánh 2 giải pháp: sử dụng Apache Kafka và RabbitMQ. Yêu cầu lập bảng so sánh chi tiết tập trung vào 3 yếu tố: Hiệu năng (Performance), Khả năng mở rộng (Scalability) và Độ tin cậy (Reliability).

**Prompt Bước 2:**
> Giả sử chúng ta chọn Kafka làm Message Broker. Hãy phân tích kịch bản What-if sau: Nếu dịch vụ gửi Email bị sập nguồn trong 3 tiếng, các tin nhắn chứa sự kiện trên Broker có bị mất không? Khi Email Service khởi động và hoạt động trở lại, làm thế nào để đảm bảo nó chỉ tiêu thụ và gửi đúng 1 email cho mỗi đơn hàng (chống gửi trùng email - cơ chế Idempotency), tránh làm phiền khách hàng? Hãy đề xuất chi tiết giải pháp sử dụng Redis làm Idempotency Key Store.

**Prompt Bước 3:**
> Đóng vai trò là một Senior Java Developer, hãy áp dụng phương pháp tư duy từng bước (Chain of Thought) để viết mã nguồn Java Spring Boot cho một Kafka Consumer tên là `OrderEventListener` (nhận `OrderCompletedEvent`).
> Ràng buộc thiết kế:
> 1. Sử dụng annotation `@KafkaListener`.
> 2. Tích hợp `RedisTemplate` để kiểm tra event ID (dựa trên giải pháp Idempotency bằng Redis ở trên) trước khi gọi Email Service gửi thư.
> 3. Nếu gặp lỗi kết nối với Mail Server, cấu hình cơ chế tự động gửi lại (Retry) và chuyển event sang Dead Letter Queue (DLQ) sau 3 lần gửi thất bại.
> 4. Ghi log đầy đủ các bước bằng `@Slf4j`.
> Hãy trình bày rõ ràng các bước suy nghĩ của bạn trước khi đưa ra mã nguồn.

---

## 3. Minh chứng thực tế (Log Chat AI)

### Log Chat - Bước 1: Tư vấn và lựa chọn Broker
**AI:**
Chào bạn, với vai trò System Designer, để phân phối sự kiện `OrderCompletedEvent` tới nhiều dịch vụ độc lập trong kiến trúc hướng sự kiện, cả Apache Kafka và RabbitMQ đều là hai ứng cử viên xuất sắc nhưng có triết lý thiết kế khác nhau.

Dưới đây là bảng so sánh chi tiết dựa trên 3 tiêu chí cốt lõi:

| Tiêu chí | Apache Kafka | RabbitMQ |
| :--- | :--- | :--- |
| **Cơ chế phân phối** | Dumb broker, smart consumer (pull-based). Lưu trữ log sự kiện tuần tự trên đĩa. | Smart broker, dumb consumer (push-based). Định tuyến linh hoạt qua các mô hình Exchange. |
| **Hiệu năng (Performance)** | **Rất cao**. Có thể xử lý hàng triệu tin nhắn mỗi giây nhờ cơ chế Sequential I/O và Zero Copy. | **Cao**, nhưng thấp hơn Kafka. Xử lý hàng chục nghìn tin nhắn mỗi giây, hiệu năng có thể giảm nếu queue đầy. |
| **Khả năng mở rộng (Scalability)** | **Tuyệt vời**. Dễ dàng mở rộng ngang (horizontal scaling) bằng cách tăng số lượng Partitions mà không ảnh hưởng hệ thống. | **Phức tạp hơn**. Hỗ trợ Clustering nhưng mở rộng ngang có thể gặp giới hạn và điểm nghẽn ở nút mạng. |
| **Độ tin cậy (Reliability)** | **Rất cao**. Dữ liệu được cấu hình Replication ra nhiều node. Tin nhắn được persist vào đĩa cứng và giữ lại theo thời gian cấu hình (Retention policy). | **Cao**. Hỗ trợ persistent messages và Quorum queues. Tin nhắn bị xóa ngay sau khi được các consumer ACK thành công. |

**Đề xuất:**
Đối với bài toán e-commerce, hệ thống cần phân phối cùng một sự kiện `OrderCompletedEvent` cho nhiều service (Email, Loyalty, Warehouse), đồng thời cần lưu vết dữ liệu lâu dài để phục vụ việc phân tích hoặc retry trong tương lai. Do đó, **Apache Kafka** là lựa chọn phù hợp nhất nhờ mô hình Publish-Subscribe mạnh mẽ và khả năng lưu trữ sự kiện bền vững.

---

### Log Chat - Bước 2: Phân tích kịch bản sập hệ thống (What-if Scenario)
**AI:**
**Phân tích kịch bản sập nguồn Email Service:**

Nếu dịch vụ gửi Email bị sập nguồn trong 3 tiếng, **tin nhắn trên Kafka sẽ không bị mất**. Kafka thiết kế dựa trên cơ chế append-only log trên đĩa cứng với chính sách giữ lại (retention policy), mặc định có thể từ vài ngày đến hàng tuần. Tin nhắn không bị xóa đi ngay cả khi đã có consumer khác đọc. 
Khi Email Service bị sập, nó đơn giản chỉ ngừng cập nhật `offset` (vị trí tin nhắn cuối cùng nó đã đọc). Khi hoạt động trở lại, Email Service sẽ tự động kéo (pull) tin nhắn bắt đầu từ `offset` cuối cùng đã được commit thành công, đảm bảo không một đơn hàng nào bị bỏ sót.

**Giải pháp Idempotency (Chống trùng lặp) với Redis:**

Vấn đề rủi ro phát sinh khi Email Service đã gửi email xong nhưng lại sập đột ngột ngay trước khi gửi commit `offset` lên Kafka. Khi khởi động lại, nó đọc lại tin nhắn cũ và gửi thêm một email thứ 2, gây spam khách hàng.

Để chống gửi trùng email (Idempotency), giải pháp sử dụng **Redis làm Idempotency Key Store** được đề xuất như sau:
1. Mỗi sự kiện `OrderCompletedEvent` sinh ra từ order service phải chứa một **Event ID duy nhất** (ví dụ: một chuỗi UUID).
2. Khi Email Service nhận được sự kiện, trước khi gọi API gửi email, nó thực hiện thao tác **SETNX** (Set if Not eXists) hoặc `setIfAbsent` trên Redis với khóa (key) là Event ID này.
3. **Nếu Redis trả về `true` (Key chưa tồn tại):** Đây là lần đầu tiên tin nhắn được xử lý. Dịch vụ lưu key vào Redis với TTL (vd: 7 ngày) và tiến hành gửi email.
4. **Nếu Redis trả về `false` (Key đã tồn tại):** Có nghĩa là sự kiện này đã được xử lý thành công (hoặc đang được xử lý). Dịch vụ sẽ lập tức **bỏ qua** tin nhắn này (không gửi mail) và commit `offset` cho Kafka một cách an toàn.

---

### Log Chat - Bước 3: Thiết kế Prompt sinh mã nguồn CoT
**AI:**
Chào bạn, dưới đây là quá trình suy nghĩ tư duy từng bước (Chain of Thought) và mã nguồn triển khai bằng Java Spring Boot dành cho bài toán này:

**Quá trình suy nghĩ (Chain of Thought):**
1. **Bước 1: Cơ chế Idempotency với Redis.** Tôi sẽ dùng `StringRedisTemplate` và phương thức `setIfAbsent(key, value, duration)`. Khóa sẽ có tiền tố `processed_event:`. Nếu phương thức trả về `false`, sự kiện đã tồn tại, ta chỉ việc `return` thoát khỏi hàm để tránh xử lý trùng.
2. **Bước 2: Viết Consumer.** Tôi sẽ dùng annotation `@KafkaListener` lắng nghe từ topic cụ thể, giải mã (deserialize) payload thành object `OrderCompletedEvent`.
3. **Bước 3: Xử lý Exception cho Retry và DLQ.** 
   - Thay vì code cứng vòng lặp try-catch với `Thread.sleep` (gây chặn luồng Kafka), Spring Kafka cung cấp cơ chế non-blocking retry thông qua bean `DefaultErrorHandler`. 
   - Nhiệm vụ của code Consumer đơn giản là: Nếu việc gửi mail bị lỗi mạng, ta phải **xóa key Redis vừa đặt** (để lần sau thử lại không bị chặn bởi Idempotency) và **ném ra (throw) một Exception**.
   - Khi Exception được ném ra, Spring Kafka container sẽ bắt lấy, tự động thử lại (Retry) 3 lần, nếu cả 3 lần vẫn Exception, nó sẽ đẩy tin nhắn đó sang **Dead Letter Queue (DLQ)** để chờ thao tác xử lý bằng tay sau đó.

**Mã nguồn Java Spring Boot:**

```java
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import java.time.Duration;

@Slf4j
@Component
@RequiredArgsConstructor
public class OrderEventListener {

    private final StringRedisTemplate redisTemplate;
    private final EmailService emailService;

    // Tiền tố lưu Idempotency key trên Redis
    private static final String IDEMPOTENCY_PREFIX = "processed_event:email:";
    private static final Duration TTL_DURATION = Duration.ofDays(7); // Giữ khóa 7 ngày

    @KafkaListener(
            topics = "order.completed.events",
            groupId = "email-service-group"
            // Việc cấu hình Retry 3 lần và DLQ thường được xử lý ở Config Bean DefaultErrorHandler
    )
    public void handleOrderCompletedEvent(@Payload OrderCompletedEvent event) {
        String eventId = event.getEventId();
        log.info("Bắt đầu nhận sự kiện OrderCompletedEvent, eventId: {}, orderId: {}", eventId, event.getOrderId());

        String redisKey = IDEMPOTENCY_PREFIX + eventId;

        // BƯỚC 1: Kiểm tra Idempotency với Redis
        Boolean isFirstProcessing = redisTemplate.opsForValue()
                .setIfAbsent(redisKey, "PROCESSING", TTL_DURATION);

        if (Boolean.FALSE.equals(isFirstProcessing)) {
            log.warn("Sự kiện {} đã được xử lý trước đó. Bỏ qua tin nhắn để tránh spam email khách hàng.", eventId);
            return; // Trả về luôn để Spring Kafka commit offset
        }

        // BƯỚC 2: Gọi dịch vụ Email
        try {
            log.info("Tiến hành gửi email xác nhận cho đơn hàng: {}", event.getOrderId());
            emailService.sendConfirmationEmail(event.getOrderId(), event.getCustomerEmail());
            
            // Đánh dấu hoàn tất
            redisTemplate.opsForValue().set(redisKey, "COMPLETED", TTL_DURATION);
            log.info("Hoàn tất gửi thư cho đơn hàng {} với sự kiện {}", event.getOrderId(), eventId);

        } catch (Exception e) {
            // BƯỚC 3: Xử lý khi lỗi kết nối
            log.error("Lỗi khi kết nối Mail Server gửi thư cho đơn hàng {}. Lý do: {}", event.getOrderId(), e.getMessage());
            
            // Phải xóa key Idempotency trong Redis để lần retry sau không bị chặn
            redisTemplate.delete(redisKey);
            
            // Ném ngoại lệ ra ngoài để Spring Kafka kích hoạt cơ chế Retry.
            // Nếu vượt quá 3 lần, DefaultErrorHandler sẽ tự động đẩy bản tin sang Dead Letter Queue (DLQ).
            throw new RuntimeException("Giao tiếp Mail Server thất bại, kích hoạt Retry cho event: " + eventId, e);
        }
    }
}

// Model DTO mô phỏng sự kiện
@lombok.Data
class OrderCompletedEvent {
    private String eventId;
    private String orderId;
    private String customerEmail;
}

// Interface mô phỏng Service
interface EmailService {
    void sendConfirmationEmail(String orderId, String email);
}
```
