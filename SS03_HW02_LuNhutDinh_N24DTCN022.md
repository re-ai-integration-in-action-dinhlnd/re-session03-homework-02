# BÀI LÀM: ĐỌC HIỂU & DÒ LỖI — ENDPOINT STREAM “GIẢ SSE”

---

**1. Phân tích nguyên nhân lỗi khiến Endpoint hoạt động như Blocking thông thường**

Mã nguồn ban đầu:

```java
@GetMapping("/api/v1/ai/stream")
public Flux<String> getStreamResponse(@RequestParam String message) {
    return chatModel.stream(new Prompt(message))
            .map(response -> response.getResult().getOutput().getText());
}

```

Các lỗi kỹ thuật và nguyên nhân cốt lõi gây ra hiện tượng blocking:

- **Thiếu khai báo Media Type SSE (`produces = MediaType.TEXT_EVENT_STREAM_VALUE`):** Mặc định, nếu không chỉ định thuộc tính `produces`, Spring WebFlux sẽ coi `Content-Type` trả về là `application/json` (hoặc `text/plain`). Với định dạng thông thường, Jackson `HttpMessageWriter` sẽ gom (buffer) toàn bộ các chunk phát ra từ `Flux<String>` cho đến khi nhận tín hiệu hoàn tất (`onComplete`), đóng gói thành một response duy nhất rồi mới gửi về client sau 15–20 giây. Để client nhận diện luồng truyền liên tục từng sự kiện (SSE), endpoint bắt buộc phải khai báo `produces = MediaType.TEXT_EVENT_STREAM_VALUE` (`Content-Type: text/event-stream`).
- **Lỗi Null-Safety khi truy xuất chuỗi Chunk (Unsafe Map):** Lệnh gọi `response.getResult().getOutput().getText()` tiềm ẩn nguy cơ ném ra `NullPointerException` hoặc trả về giá trị `null`. Trong thực tế, chunk đầu tiên hoặc chunk cuối cùng của LLM thường chỉ chứa metadata/token usage mà không chứa text payload. Khi `Flux` gặp giá trị null, Reactive Streams sẽ ngắt luồng và ném ngoại lệ (`NullPointerException`).
- **Cấu hình Hạ tầng mạng / Proxy Buffering:** Khi triển khai qua Nginx hoặc Reverse Proxy, nếu không vô hiệu hóa tính năng buffering (`proxy_buffering off;` hoặc gửi header `X-Accel-Buffering: no`), Proxy sẽ tự gom các chunk cho đủ bộ đệm rồi mới đẩy về client, làm mất tính chất streaming real-time.

---

**2. Cơ chế Stream SSE của Spring WebFlux**

- **Thiết lập kết nối liên tục (Persistent Connection):** Client gửi HTTP GET kèm header `Accept: text/event-stream`. Server phản hồi HTTP 200 OK với `Content-Type: text/event-stream` và `Transfer-Encoding: chunked`, đồng thời giữ socket TCP luôn mở.
- **Cơ chế Reactive Push bất đồng bộ:** Phương thức `chatModel.stream(prompt)` khởi tạo một Publisher trả về `Flux<ChatResponse>`. Khi LLM sinh ra token mới, Publisher phát sự kiện `onNext(chunk)`. WebFlux định dạng chunk theo chuẩn SSE (`data: token_content\n\n`) và lập tức flush trực tiếp xuống socket TCP về client mà không chờ đủ bộ đệm (Zero Buffer Delay).
- **Kết thúc vòng đời Stream:** Khi LLM sinh xong token cuối cùng, Publisher phát tín hiệu `onComplete()`, WebFlux tự động hoàn tất luồng và đóng kết nối SSE an toàn.

---

**3. Mã nguồn Java Controller hoàn chỉnh & tối ưu**

```java
package com.rlogistics.customs.controller;

import org.springframework.ai.chat.model.ChatModel;
import org.springframework.ai.chat.prompt.Prompt;
import org.springframework.http.MediaType;
import org.springframework.util.StringUtils;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;

import java.util.Optional;

@RestController
@RequestMapping("/api/v1/ai")
@CrossOrigin(origins = "*")
public class CustomsStreamChatController {

    private final ChatModel chatModel;

    public CustomsStreamChatController(ChatModel chatModel) {
        this.chatModel = chatModel;
    }

    /**
     * Endpoint tra cứu thông quan dạng Server-Sent Events (SSE) Real-time
     */
    @GetMapping(value = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<String> getStreamResponse(@RequestParam(name = "message") String message) {

        if (!StringUtils.hasText(message)) {
            return Flux.just("Nội dung câu hỏi không được để trống.");
        }

        Prompt prompt = new Prompt(message);

        return chatModel.stream(prompt)
                .map(chatResponse -> Optional.ofNullable(chatResponse)
                        .map(cr -> cr.getResult())
                        .map(res -> res.getOutput())
                        .map(out -> out.getText())
                        .orElse("")
                )
                .filter(StringUtils::hasLength)
                .onErrorResume(e -> Flux.just("\n[Lỗi kết nối stream: " + e.getMessage() + "]"));
    }
}

```

---

**4. Kiểm thử thực tế với cURL**

```bash
curl -N -H "Accept: text/event-stream" "http://localhost:8080/api/v1/ai/stream?message=Quy%20trinh%20thong%20quan%20hang%20nhap%20khau%20gom%20nhung%20buoc%20nao"

```
