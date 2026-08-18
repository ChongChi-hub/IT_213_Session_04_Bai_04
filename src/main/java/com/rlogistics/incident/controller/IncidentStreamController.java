package com.rlogistics.incident.controller;

import org.springframework.ai.chat.model.ChatModel;
import org.springframework.ai.chat.prompt.Prompt;
import org.springframework.ai.openai.OpenAiChatOptions;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.server.reactive.ServerHttpResponse;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;

@RestController
public class IncidentStreamController {

    private final ChatModel chatModel;

    public IncidentStreamController(ChatModel chatModel) {
        this.chatModel = chatModel;
    }

    /**
     * Endpoint SSE truyền luồng token phản hồi từ AI theo thời gian thực.
     *
     * @param rawMessage Tin nhắn thô từ tài xế
     * @param temp       Temperature (mặc định 0.5 - cân bằng giữa sáng tạo và chính xác)
     * @param maxTokens  Giới hạn token đầu ra tối đa (mặc định 1000)
     */
    @GetMapping(value = "/api/v1/incident/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<String> streamIncidentAnalysis(
            @RequestParam String rawMessage,
            @RequestParam(defaultValue = "0.5") Double temp,
            @RequestParam(defaultValue = "1000") Integer maxTokens,
            ServerHttpResponse response) {

        // Chống Nginx reverse proxy buffer luồng SSE
        response.getHeaders().set("X-Accel-Buffering", "no");
        response.getHeaders().set(HttpHeaders.CACHE_CONTROL, "no-cache");

        // Cấu hình ghi đè tham số LLM động theo từng request
        OpenAiChatOptions dynamicOptions = OpenAiChatOptions.builder()
                .temperature(temp)
                .maxTokens(maxTokens)
                .build();

        String promptText = """
                Bạn là chuyên gia phân tích sự cố vận tải của R-Logistics.
                Hãy phân tích chi tiết tin nhắn sau từ tài xế và đưa ra đánh giá:
                
                "%s"
                """.formatted(rawMessage);

        Prompt prompt = new Prompt(promptText, dynamicOptions);

        return chatModel.stream(prompt)
                .filter(chatResponse -> chatResponse.getResult() != null
                        && chatResponse.getResult().getOutput() != null
                        && chatResponse.getResult().getOutput().getText() != null)
                .map(chatResponse -> chatResponse.getResult().getOutput().getText());
    }
}
