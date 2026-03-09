package com.notifications.notification_service.service;

import com.notifications.notification_service.model.PaymentEventMessage;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

/**
 * Kafka producer for payment notification events.
 * Publishes payment status change events to the
 * 'payment-notifications' topic for async processing.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class PaymentEventProducer {

    private static final String TOPIC = "payment-notifications";

    private final KafkaTemplate<String, PaymentEventMessage> kafkaTemplate;

    /**
     * Publishes a payment event to the Kafka topic.
     * Uses the paymentId as the message key for partition ordering —
     * all events for the same payment go to the same partition.
     *
     * @param event the payment event to publish
     */
    public void publishPaymentEvent(PaymentEventMessage event) {
        CompletableFuture<SendResult<String, PaymentEventMessage>> future =
                kafkaTemplate.send(TOPIC, event.getPaymentId(), event);

        future.whenComplete((result, ex) -> {
            if (ex == null) {
                log.info("Payment event published successfully. " +
                        "PaymentId: {}, EventType: {}, Partition: {}, Offset: {}",
                        event.getPaymentId(),
                        event.getEventType(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            } else {
                log.error("Failed to publish payment event. " +
                        "PaymentId: {}, EventType: {}, Error: {}",
                        event.getPaymentId(),
                        event.getEventType(),
                        ex.getMessage());
            }
        });
    }
}