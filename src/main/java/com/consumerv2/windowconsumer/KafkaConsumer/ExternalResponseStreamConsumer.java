package com.consumerv2.windowconsumer.KafkaConsumer;

import com.consumerv2.windowconsumer.dto.ResponsePayload;
import com.consumerv2.windowconsumer.entity.RequestResponse;
import com.consumerv2.windowconsumer.repo.RequestResponseRepository;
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
import java.util.List;

@Component
@Slf4j
public class ExternalResponseStreamConsumer {

    private final WindowStateManager windowStateManager;
    private final RequestResponseRepository repository;
    private final ObjectMapper objectMapper;

    @Value("${kafka.topic.external-service}")
    private String topicName;

    @Value("${kafka.window.duration-minutes}")
    private int windowDurationMinutes;

    public ExternalResponseStreamConsumer(WindowStateManager windowStateManager,
                                          RequestResponseRepository repository,
                                          ObjectMapper objectMapper) {
        this.windowStateManager = windowStateManager;
        this.repository = repository;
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
                    String transactionId = response.getTransactionId();

                    // Check if window is already closed for this transaction
                    if (windowStateManager.isWindowClosed(transactionId)) {
                        log.warn("Response REJECTED - Window already closed for TransactionID: {}, RequestID: {} (Late arrival - transaction already processed)",
                                transactionId, response.getRequestId());
                        return;
                    }

                    log.info("Response received - TransactionID: {}, RequestID: {}, Amount: {}, TaxRate: {}",
                            transactionId,
                            response.getRequestId(),
                            response.getAmount(),
                            response.getTaxRate());

                    // Get expected count from database
                    int expectedCount = getExpectedRequestCount(transactionId);

                    // Try to get or create window (will return null if already closed)
                    WindowStateManager.WindowState window = windowStateManager.getOrCreateWindow(
                            transactionId,
                            Duration.ofMinutes(windowDurationMinutes),
                            expectedCount
                    );

                    // If window creation failed (transaction already closed), reject
                    if (window == null) {
                        log.warn("Response REJECTED - Cannot create window, TransactionID: {} already finalized, RequestID: {}",
                                transactionId, response.getRequestId());
                        return;
                    }

                    window.addResponse(response);

                    int currentCount = window.getResponses().size();
                    boolean isComplete = window.isComplete();

                    if (isComplete) {
                        log.info("All responses received! - TransactionID: {}, Count: {}/{}, Window will close immediately",
                                transactionId, currentCount, expectedCount);
                    } else {
                        log.info("Added to window - TransactionID: {}, Current count: {}/{}, Time remaining: {} seconds",
                                transactionId,
                                currentCount,
                                expectedCount,
                                window.getRemainingSeconds());
                    }
                });

        return sourceStream;
    }

    /**
     * Get the expected number of requests for a transaction from database
     */
    private int getExpectedRequestCount(String transactionId) {
        try {
            List<RequestResponse> allRequests = repository.findByTransactionId(transactionId);
            return allRequests.size();
        } catch (Exception e) {
            log.error("Failed to get expected count for TransactionID: {}, defaulting to 0", transactionId, e);
            return 0;
        }
    }

    private ResponsePayload parseAndCleanResponse(String rawValue) {
        try {
            String cleanedValue = rawValue;

            if (rawValue.startsWith("\"") && rawValue.endsWith("\"")) {
                cleanedValue = objectMapper.readValue(rawValue, String.class);
            }

            return objectMapper.readValue(cleanedValue, ResponsePayload.class);

        } catch (Exception e) {
            log.error("Failed to parse message: {}", rawValue, e);
            return null;
        }
    }
}
