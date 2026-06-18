package com.example.producer.service;

import com.example.producer.model.OrderEvent;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

@Service
public class OrderProducerService {

    private static final Logger log = LoggerFactory.getLogger(OrderProducerService.class);

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    @Value("${kafka.topics.orders}")
    private String ordersTopic;

    public OrderProducerService(KafkaTemplate<String, String> kafkaTemplate,
                                ObjectMapper objectMapper) {
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
    }

    public void publishOrderEvent(OrderEvent event) {
        try {
            String payload = objectMapper.writeValueAsString(event);

            // Use orderId as partition key — ensures all events for the same order
            // land on the same partition, preserving ordering per order
            CompletableFuture<SendResult<String, String>> future =
                    kafkaTemplate.send(ordersTopic, event.getOrderId(), payload);

            future.whenComplete((result, ex) -> {
                if (ex != null) {
                    log.error("Failed to publish order event [orderId={}]: {}",
                            event.getOrderId(), ex.getMessage());
                } else {
                    log.info("Published order event [orderId={}, partition={}, offset={}]",
                            event.getOrderId(),
                            result.getRecordMetadata().partition(),
                            result.getRecordMetadata().offset());
                }
            });

        } catch (JsonProcessingException e) {
            log.error("Serialisation failed for orderId={}", event.getOrderId(), e);
            throw new RuntimeException("Failed to serialise order event", e);
        }
    }
}
