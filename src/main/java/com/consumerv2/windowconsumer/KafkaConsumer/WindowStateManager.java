package com.consumerv2.windowconsumer.KafkaConsumer;

import com.consumerv2.windowconsumer.dto.ResponsePayload;
import lombok.Data;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

@Component
@Slf4j
public class WindowStateManager {

    private final Map<String, WindowState> activeWindows = new ConcurrentHashMap<>();

    @Data
    public static class WindowState {
        private final String transactionId;
        private final Instant windowStart;
        private final Instant windowEnd;
        private final List<ResponsePayload> responses;
        private volatile boolean processed;

        public WindowState(String transactionId, Duration windowDuration) {
            this.transactionId = transactionId;
            this.windowStart = Instant.now();
            this.windowEnd = windowStart.plus(windowDuration);
            this.responses = Collections.synchronizedList(new ArrayList<>());
            this.processed = false;
        }

        public void addResponse(ResponsePayload response) {
            responses.add(response);
        }

        public boolean isExpired() {
            return Instant.now().isAfter(windowEnd);
        }

        public long getRemainingSeconds() {
            return Duration.between(Instant.now(), windowEnd).toSeconds();
        }
    }

    public WindowState getOrCreateWindow(String transactionId, Duration windowDuration) {
        return activeWindows.computeIfAbsent(transactionId, id -> {
            WindowState state = new WindowState(id, windowDuration);
            log.info("🪟 New window opened - TransactionID: {}, WindowStart: {}, WindowEnd: {}, Duration: {} minutes",
                    id, state.getWindowStart(), state.getWindowEnd(), windowDuration.toMinutes());
            return state;
        });
    }

    public List<WindowState> getExpiredWindows() {
        List<WindowState> expired = new ArrayList<>();
        activeWindows.forEach((id, state) -> {
            if (state.isExpired() && !state.isProcessed()) {
                expired.add(state);
            }
        });
        return expired;
    }

    public void markProcessed(String transactionId) {
        WindowState state = activeWindows.get(transactionId);
        if (state != null) {
            state.setProcessed(true);
        }
    }

    public void removeWindow(String transactionId) {
        activeWindows.remove(transactionId);
        log.debug("🗑️ Removed window for TransactionID: {}", transactionId);
    }

    public void cleanup() {
        activeWindows.entrySet().removeIf(entry ->
                entry.getValue().isProcessed() &&
                        entry.getValue().isExpired()
        );
    }
}
