package com.notifications.notification_service.controller;

import com.notifications.notification_service.model.NotificationEvent;
import com.notifications.notification_service.model.PaymentEventMessage;
import com.notifications.notification_service.service.NotificationService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;

/**
 * REST controller for the Notification Service.
 * Exposes endpoints for publishing payment events
 * and querying notification history.
 * Base URL: /api/notifications
 */
@RestController
@RequestMapping("/api/notifications")
@RequiredArgsConstructor
public class NotificationController {

    private final NotificationService notificationService;

    /**
     * Publishes a payment event to Kafka.
     * The event is processed asynchronously by the consumer.
     *
     * @param event the payment event to publish
     * @return confirmation message with HTTP 202 Accepted
     */
    @PostMapping("/publish")
    public ResponseEntity<String> publishPaymentEvent(
            @RequestBody PaymentEventMessage event) {
        notificationService.publishPaymentEvent(event);
        return ResponseEntity.status(HttpStatus.ACCEPTED)
                .body("Payment event published to Kafka successfully. " +
                      "EventType: " + event.getEventType());
    }

    /**
     * Retrieves all notification events.
     *
     * @return list of all notifications with HTTP 200
     */
    @GetMapping
    public ResponseEntity<List<NotificationEvent>> getAllNotifications() {
        return ResponseEntity.ok(notificationService.getAllNotifications());
    }

    /**
     * Retrieves a notification by ID.
     *
     * @param id the notification ID from URL path
     * @return the notification with HTTP 200
     */
    @GetMapping("/{id}")
    public ResponseEntity<NotificationEvent> getNotificationById(
            @PathVariable Long id) {
        return ResponseEntity.ok(notificationService.getNotificationById(id));
    }

    /**
     * Retrieves all notifications for a specific recipient email.
     *
     * @param email the recipient email from query parameter
     * @return list of notifications with HTTP 200
     */
    @GetMapping("/recipient")
    public ResponseEntity<List<NotificationEvent>> getByEmail(
            @RequestParam String email) {
        return ResponseEntity.ok(
                notificationService.getNotificationsByEmail(email));
    }

    /**
     * Retrieves all notifications by status.
     *
     * @param status the notification status from query parameter
     * @return list of notifications with HTTP 200
     */
    @GetMapping("/status")
    public ResponseEntity<List<NotificationEvent>> getByStatus(
            @RequestParam String status) {
        return ResponseEntity.ok(
                notificationService.getNotificationsByStatus(status));
    }
}