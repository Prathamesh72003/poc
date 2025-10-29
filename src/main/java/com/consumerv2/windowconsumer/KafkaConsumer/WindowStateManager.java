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
        private final int expectedCount;
        private volatile boolean processed;
        private volatile boolean closed;

        public WindowState(String transactionId, Duration windowDuration, int expectedCount) {
            this.transactionId = transactionId;
            this.windowStart = Instant.now();
            this.windowEnd = windowStart.plus(windowDuration);
            this.responses = Collections.synchronizedList(new ArrayList<>());
            this.expectedCount = expectedCount;
            this.processed = false;
            this.closed = false;
        }

        public synchronized void addResponse(ResponsePayload response) {
            responses.add(response);
        }

        public boolean isExpired() {
            return Instant.now().isAfter(windowEnd);
        }

        public boolean isComplete() {
            return responses.size() >= expectedCount;
        }

        public long getRemainingSeconds() {
            return Duration.between(Instant.now(), windowEnd).toSeconds();
        }
    }

    public WindowState getOrCreateWindow(String transactionId, Duration windowDuration, int expectedCount) {
        return activeWindows.computeIfAbsent(transactionId, id -> {
            WindowState state = new WindowState(id, windowDuration, expectedCount);
            log.info("🪟 New window opened - TransactionID: {}, Expected responses: {}, WindowStart: {}, WindowEnd: {}, Duration: {} minutes",
                    id, expectedCount, state.getWindowStart(), state.getWindowEnd(), windowDuration.toMinutes());
            return state;
        });
    }

    public List<WindowState> getWindowsReadyToProcess() {
        List<WindowState> ready = new ArrayList<>();
        activeWindows.forEach((id, state) -> {
            if (!state.isProcessed() && !state.isClosed()) {
                // Process if: window expired OR all responses received
                if (state.isExpired() || state.isComplete()) {
                    ready.add(state);
                }
            }
        });
        return ready;
    }

    public boolean isWindowClosed(String transactionId) {
        WindowState state = activeWindows.get(transactionId);
        return state != null && state.isClosed();
    }

    public Map<String, WindowState> getActiveWindows() {
        return new HashMap<>(activeWindows);
    }

    public int getActiveWindowCount() {
        return (int) activeWindows.values().stream()
                .filter(state -> !state.isClosed())
                .count();
    }

    public void markProcessed(String transactionId) {
        WindowState state = activeWindows.get(transactionId);
        if (state != null) {
            state.setProcessed(true);
            state.setClosed(true);
        }
    }

    public void removeWindow(String transactionId) {
        activeWindows.remove(transactionId);
        log.debug("🗑️ Removed window for TransactionID: {}", transactionId);
    }

    public void cleanup() {
        activeWindows.entrySet().removeIf(entry -> {
            WindowState state = entry.getValue();
            // Remove if processed and either expired or complete
            boolean shouldRemove = state.isProcessed() && state.isClosed();
            if (shouldRemove) {
                log.debug("🧹 Cleaning up window for TransactionID: {}", entry.getKey());
            }
            return shouldRemove;
        });
    }
}

