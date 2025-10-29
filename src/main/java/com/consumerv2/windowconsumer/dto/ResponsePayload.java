package com.consumerv2.windowconsumer.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class ResponsePayload {
    private Double amount;

    @JsonProperty("request_id")
    private String requestId;

    @JsonProperty("transaction_id")
    private String transactionId;

    private Double taxRate;
}
