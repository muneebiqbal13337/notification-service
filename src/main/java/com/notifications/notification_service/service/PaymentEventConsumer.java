package com.notifications.notification_service.service;

import com.notifications.notification_service.model.NotificationEvent;
import com.notifications.notification_service.model.PaymentEventMessage;
import com.notifications.notification_service.repository.NotificationEventRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;

/**
 * Kafka consumer for payment notification events.
 * Listens to the 'payment-notifications' topic and processes
 * each event by generating and persisting a notification.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class PaymentEventConsumer {

    private final NotificationEventRepository notificationEventRepository;

    /**
     * Listens for payment events on the 'payment-notifications' topic.
     * For each event received, generates an appropriate notification
     * message and persists it to the database.
     *
     * @param event the payment event message received from Kafka
     */
    @KafkaListener(topics = "payment-notifications",
                   groupId = "notification-group")
    public void consumePaymentEvent(PaymentEventMessage event) {
        log.info("Received payment event. PaymentId: {}, EventType: {}",
                event.getPaymentId(), event.getEventType());

        try {
            String message = buildNotificationMessage(event);

            NotificationEvent notification = new NotificationEvent();
            notification.setEventType(event.getEventType());
            notification.setEntityId(event.getPaymentId());
            notification.setRecipientEmail(event.getPayerEmail());
            notification.setMessage(message);
            notification.setStatus("DELIVERED");
            notification.setProcessedAt(LocalDateTime.now());

            notificationEventRepository.save(notification);

            log.info("Notification saved successfully. " +
                    "Recipient: {}, EventType: {}",
                    event.getPayerEmail(), event.getEventType());

        } catch (Exception ex) {
            log.error("Failed to process payment event. " +
                    "PaymentId: {}, Error: {}",
                    event.getPaymentId(), ex.getMessage());

            saveFailedNotification(event, ex.getMessage());
        }
    }

    /**
     * Builds a human-readable notification message based on event type.
     *
     * @param event the payment event
     * @return formatted notification message
     */
    private String buildNotificationMessage(PaymentEventMessage event) {
        return switch (event.getEventType()) {
            case "PAYMENT_COMPLETED" ->
                String.format("Dear %s, your payment of %s %s has been " +
                        "successfully processed. Payment ID: %s",
                        event.getPayerName(), event.getAmount(),
                        event.getCurrency(), event.getPaymentId());
            case "PAYMENT_FAILED" ->
                String.format("Dear %s, your payment of %s %s has failed. " +
                        "Please try again. Payment ID: %s",
                        event.getPayerName(), event.getAmount(),
                        event.getCurrency(), event.getPaymentId());
            case "PAYMENT_REFUNDED" ->
                String.format("Dear %s, your payment of %s %s has been " +
                        "refunded. Payment ID: %s",
                        event.getPayerName(), event.getAmount(),
                        event.getCurrency(), event.getPaymentId());
            default ->
                String.format("Dear %s, there has been an update to your " +
                        "payment %s. Status: %s",
                        event.getPayerName(), event.getPaymentId(),
                        event.getEventType());
        };
    }

    /**
     * Saves a failed notification for retry or audit purposes.
     *
     * @param event the payment event that failed
     * @param errorMessage the error that occurred
     */
    private void saveFailedNotification(PaymentEventMessage event,
                                         String errorMessage) {
        try {
            NotificationEvent failed = new NotificationEvent();
            failed.setEventType(event.getEventType());
            failed.setEntityId(event.getPaymentId());
            failed.setRecipientEmail(event.getPayerEmail());
            failed.setMessage("Failed to process: " + errorMessage);
            failed.setStatus("FAILED");
            failed.setRetryCount(1);
            failed.setProcessedAt(LocalDateTime.now());
            notificationEventRepository.save(failed);
        } catch (Exception ex) {
            log.error("Failed to save failed notification: {}", ex.getMessage());
        }
    }
}