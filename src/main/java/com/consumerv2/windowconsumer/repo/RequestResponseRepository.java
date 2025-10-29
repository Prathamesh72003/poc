package com.consumerv2.windowconsumer.repo;

import com.consumerv2.windowconsumer.entity.RequestResponse;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Optional;

@Repository
public interface RequestResponseRepository extends JpaRepository<RequestResponse, Long> {

    Optional<RequestResponse> findByTransactionIdAndRequestId(String transactionId, String requestId);

    List<RequestResponse> findByTransactionIdAndResJsonIsNull(String transactionId);

    List<RequestResponse> findByTransactionId(String transactionId);
}
