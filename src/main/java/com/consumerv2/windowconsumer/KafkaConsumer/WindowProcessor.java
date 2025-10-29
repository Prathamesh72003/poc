package com.consumerv2.windowconsumer.KafkaConsumer;

import com.consumerv2.windowconsumer.dto.ResponsePayload;
import com.consumerv2.windowconsumer.entity.RequestResponse;
import com.consumerv2.windowconsumer.repo.RequestResponseRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

@Component
@Slf4j
public class WindowProcessor {

    private final WindowStateManager windowStateManager;
    private final RequestResponseRepository repository;
    private final ObjectMapper objectMapper;

    @Value("${kafka.default-tax-rate}")
    private double defaultTaxRate;

    public WindowProcessor(WindowStateManager windowStateManager,
                           RequestResponseRepository repository,
                           ObjectMapper objectMapper) {
        this.windowStateManager = windowStateManager;
        this.repository = repository;
        this.objectMapper = objectMapper;
    }

    /**
     * Check every 10 seconds for windows ready to process
     */
    @Scheduled(fixedRate = 10000, initialDelay = 10000)
    public void processExpiredWindows() {
        List<WindowStateManager.WindowState> readyWindows = windowStateManager.getWindowsReadyToProcess();

        if (!readyWindows.isEmpty()) {
            log.info("⏰ Found {} windows ready to process", readyWindows.size());
        }

        for (WindowStateManager.WindowState window : readyWindows) {
            try {
                processWindow(window);
            } catch (Exception e) {
                log.error("❌ Error processing window for TransactionID: {}",
                        window.getTransactionId(), e);
            }
        }

        // Cleanup processed windows
        windowStateManager.cleanup();
    }

    private void processWindow(WindowStateManager.WindowState window) {
        String transactionId = window.getTransactionId();
        List<ResponsePayload> responses = window.getResponses();
        int expectedCount = window.getExpectedCount();

        String closureReason = window.isComplete() ? "All responses received" : "Window timeout";

        log.info("🔔 Window CLOSING for TransactionID: {} - Reason: {} - Received {}/{} responses (Window duration: {} minutes)",
                transactionId,
                closureReason,
                responses.size(),
                expectedCount,
                java.time.Duration.between(window.getWindowStart(), window.getWindowEnd()).toMinutes());

        try {
            // Update DB with received responses
            int updatedCount = updateDatabaseWithResponses(transactionId, responses);
            log.info("✅ DB updated - TransactionID: {}, Updated records: {}",
                    transactionId, updatedCount);

            // Apply default tax for missing responses (only if some are missing)
            if (responses.size() < expectedCount) {
                int defaultedCount = applyDefaultTaxForMissingResponses(transactionId);
                if (defaultedCount > 0) {
                    log.info("⚠️ Applied default tax - TransactionID: {}, Missing responses: {}",
                            transactionId, defaultedCount);
                }
            }

            log.info("🎉 Transaction processing complete - TransactionID: {}", transactionId);

            // Mark as processed and closed
            windowStateManager.markProcessed(transactionId);

        } catch (Exception e) {
            log.error("❌ Error processing transaction: {}", transactionId, e);
        }
    }

    private int updateDatabaseWithResponses(String transactionId, List<ResponsePayload> responses) {
        int updatedCount = 0;

        for (ResponsePayload response : responses) {
            Optional<RequestResponse> recordOpt = repository
                    .findByTransactionIdAndRequestId(transactionId, response.getRequestId());

            if (recordOpt.isPresent()) {
                RequestResponse record = recordOpt.get();

                try {
                    String responseJson = objectMapper.writeValueAsString(response);
                    record.setResJson(responseJson);
                    record.setTaxRate(response.getTaxRate());

                    repository.save(record);
                    updatedCount++;

                    log.info("✏️ Updated DB record - RequestID: {}, TaxRate: {}",
                            response.getRequestId(), response.getTaxRate());

                } catch (Exception e) {
                    log.error("❌ Failed to update record for RequestID: {}",
                            response.getRequestId(), e);
                }
            } else {
                log.warn("⚠️ No DB record found - TransactionID: {}, RequestID: {}",
                        transactionId, response.getRequestId());
            }
        }

        return updatedCount;
    }

    private int applyDefaultTaxForMissingResponses(String transactionId) {
        List<RequestResponse> missingResponses = repository
                .findByTransactionIdAndResJsonIsNull(transactionId);

        for (RequestResponse record : missingResponses) {
            try {
                Map<String, String> defaultResponse = new HashMap<>();
                defaultResponse.put("note", "default tax applied");

                String defaultJson = objectMapper.writeValueAsString(defaultResponse);
                record.setResJson(defaultJson);
                record.setTaxRate(defaultTaxRate);

                repository.save(record);

                log.info("🔧 Applied default tax - RequestID: {}, DefaultRate: {}%",
                        record.getRequestId(), defaultTaxRate);

            } catch (Exception e) {
                log.error("❌ Failed to apply default tax for RequestID: {}",
                        record.getRequestId(), e);
            }
        }

        return missingResponses.size();
    }
}