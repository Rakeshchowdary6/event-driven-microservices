package com.example.consumer.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.util.Map;

@Service
public class OrderConsumerService {

    private static final Logger log = LoggerFactory.getLogger(OrderConsumerService.class);

    private final ObjectMapper objectMapper;
    private final ProcessedEventRepository processedEventRepository;

    public OrderConsumerService(ObjectMapper objectMapper,
                                ProcessedEventRepository processedEventRepository) {
        this.objectMapper = objectMapper;
        this.processedEventRepository = processedEventRepository;
    }

    @KafkaListener(topics = "${kafka.topics.orders}", groupId = "${spring.kafka.consumer.group-id}")
    public void consumeOrderEvent(
            @Payload String message,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            Acknowledgment acknowledgment) {

        try {
            Map<?, ?> event = objectMapper.readValue(message, Map.class);
            String idempotencyKey = (String) event.get("idempotencyKey");
            String orderId = (String) event.get("orderId");

            log.info("Received order event [orderId={}, partition={}, offset={}]",
                    orderId, partition, offset);

            // Idempotency guard — skip if already processed
            if (processedEventRepository.existsByIdempotencyKey(idempotencyKey)) {
                log.warn("Duplicate event skipped [orderId={}, key={}]", orderId, idempotencyKey);
                acknowledgment.acknowledge();
                return;
            }

            processEvent(event);

            // Record as processed before acknowledging
            processedEventRepository.save(idempotencyKey);
            acknowledgment.acknowledge();

            log.info("Successfully processed order event [orderId={}]", orderId);

        } catch (Exception e) {
            log.error("Error processing order event: {}", e.getMessage(), e);
            // Do NOT acknowledge — error handler will retry then route to DLQ
            throw new RuntimeException("Consumer processing failed", e);
        }
    }

    @KafkaListener(topics = "${kafka.topics.orders}.DLT", groupId = "${spring.kafka.consumer.group-id}-dlq")
    public void consumeDeadLetter(@Payload String message) {
        log.error("Dead-letter message received — manual investigation required: {}", message);
        // In production: raise an alert, write to audit log, notify on-call
    }

    private void processEvent(Map<?, ?> event) {
        // Business logic lives here — kept generic intentionally
        log.info("Processing event for orderId={} amount={} currency={}",
                event.get("orderId"), event.get("amount"), event.get("currency"));
    }
}
