package com.consumerv2.windowconsumer.KafkaConsumer;

import com.consumerv2.windowconsumer.dto.ResponsePayload;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.stereotype.Component;

import java.time.Duration;

@Component
@Slf4j
public class ExternalResponseStreamConsumer {

    private final WindowStateManager windowStateManager;
    private final ObjectMapper objectMapper;

    @Value("${kafka.topic.external-service}")
    private String topicName;

    @Value("${kafka.window.duration-minutes}")
    private int windowDurationMinutes;

    public ExternalResponseStreamConsumer(WindowStateManager windowStateManager,
                                          ObjectMapper objectMapper) {
        this.windowStateManager = windowStateManager;
        this.objectMapper = objectMapper;
    }

    @Bean
    public KStream<String, String> processResponseStream(StreamsBuilder streamsBuilder) {

        KStream<String, String> sourceStream = streamsBuilder
                .stream(topicName, Consumed.with(Serdes.String(), Serdes.String()));

        sourceStream
                .mapValues(this::parseAndCleanResponse)
                .filter((key, value) -> value != null)
                .foreach((key, response) -> {
                    log.info("📨 Response received - TransactionID: {}, RequestID: {}, Amount: {}, TaxRate: {}",
                            response.getTransactionId(),
                            response.getRequestId(),
                            response.getAmount(),
                            response.getTaxRate());

                    // Add to window state
                    WindowStateManager.WindowState window = windowStateManager.getOrCreateWindow(
                            response.getTransactionId(),
                            Duration.ofMinutes(windowDurationMinutes)
                    );
                    window.addResponse(response);

                    log.info("🔄 Added to window - TransactionID: {}, Current count: {}, Time remaining: {} seconds",
                            response.getTransactionId(),
                            window.getResponses().size(),
                            window.getRemainingSeconds());
                });

        return sourceStream;
    }

    private ResponsePayload parseAndCleanResponse(String rawValue) {
        try {
            // Filter out heartbeat messages
            if (rawValue.contains("\"heartbeat\":true")) {
                log.debug("💓 Heartbeat received");
                return null;
            }

            String cleanedValue = rawValue;

            if (rawValue.startsWith("\"") && rawValue.endsWith("\"")) {
                cleanedValue = objectMapper.readValue(rawValue, String.class);
            }

            return objectMapper.readValue(cleanedValue, ResponsePayload.class);

        } catch (Exception e) {
            log.error("❌ Failed to parse message: {}", rawValue, e);
            return null;
        }
    }
}
