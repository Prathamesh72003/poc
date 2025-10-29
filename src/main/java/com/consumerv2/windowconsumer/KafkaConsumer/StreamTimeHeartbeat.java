package com.consumerv2.windowconsumer.KafkaConsumer;
import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;

@Component
@EnableScheduling
@Slf4j
public class StreamTimeHeartbeat {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final AtomicLong heartbeatCount = new AtomicLong(0);

    @Value("${kafka.topic.external-service}")
    private String topicName;

    public StreamTimeHeartbeat(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    @PostConstruct
    public void init() {
        log.info("🚀 StreamTimeHeartbeat initialized - Will send heartbeats every 30s to topic: {}", topicName);
    }

    /**
     * Sends heartbeat messages every 30 seconds to advance stream time
     * This ensures windows close even when no real messages arrive
     */
    @Scheduled(fixedRate = 30000, initialDelay = 5000) // Every 30 seconds, start after 5 seconds
    public void sendHeartbeat() {
        try {
            long count = heartbeatCount.incrementAndGet();
            String heartbeat = "{\"heartbeat\":true,\"timestamp\":" + System.currentTimeMillis() + "}";

            CompletableFuture<SendResult<String, String>> future =
                    kafkaTemplate.send(topicName, "HEARTBEAT-" + count, heartbeat);

            future.whenComplete((result, ex) -> {
                if (ex == null) {
                    log.info("💓 Heartbeat #{} sent successfully to topic: {}", count, topicName);
                } else {
                    log.error("❌ Failed to send heartbeat #{}: {}", count, ex.getMessage());
                }
            });

        } catch (Exception e) {
            log.error("❌ Exception while sending heartbeat", e);
        }
    }
}

