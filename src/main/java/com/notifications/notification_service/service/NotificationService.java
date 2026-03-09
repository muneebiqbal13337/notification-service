package com.notifications.notification_service.service;

import com.notifications.notification_service.exception.ResourceNotFoundException;
import com.notifications.notification_service.model.NotificationEvent;
import com.notifications.notification_service.model.PaymentEventMessage;
import com.notifications.notification_service.repository.NotificationEventRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.List;

/**
 * Service layer for notification management.
 * Handles publishing payment events and querying notification history.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class NotificationService {

    private final NotificationEventRepository notificationEventRepository;
    private final PaymentEventProducer paymentEventProducer;

    /**
     * Publishes a payment event to Kafka for async notification processing.
     *
     * @param event the payment event to publish
     */
    public void publishPaymentEvent(PaymentEventMessage event) {
        log.info("Publishing payment event. PaymentId: {}, EventType: {}",
                event.getPaymentId(), event.getEventType());
        paymentEventProducer.publishPaymentEvent(event);
    }

    /**
     * Retrieves all notification events.
     *
     * @return list of all notifications
     */
    public List<NotificationEvent> getAllNotifications() {
        return notificationEventRepository.findAll();
    }

    /**
     * Retrieves a notification by ID.
     *
     * @param id the notification ID
     * @return the notification if found
     * @throws ResourceNotFoundException if not found
     */
    public NotificationEvent getNotificationById(Long id) {
        return notificationEventRepository.findById(id)
                .orElseThrow(() -> new ResourceNotFoundException(
                        "Notification", "id: " + id));
    }

    /**
     * Retrieves all notifications for a specific recipient email.
     *
     * @param email the recipient email
     * @return list of notifications for the email
     */
    public List<NotificationEvent> getNotificationsByEmail(String email) {
        return notificationEventRepository.findByRecipientEmail(email);
    }

    /**
     * Retrieves all notifications by status.
     *
     * @param status the notification status e.g. PENDING, DELIVERED, FAILED
     * @return list of notifications with the given status
     */
    public List<NotificationEvent> getNotificationsByStatus(String status) {
        return notificationEventRepository.findByStatus(status);
    }
}