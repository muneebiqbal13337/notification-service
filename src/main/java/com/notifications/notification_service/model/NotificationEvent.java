package com.notifications.notification_service.model;

import jakarta.persistence.*;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.AllArgsConstructor;
import java.time.LocalDateTime;

/**
 * Represents a notification event stored in the database.
 * Every event published to Kafka is persisted here for
 * audit trail and retry purposes.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
@Entity
@Table(name = "notification_events")
public class NotificationEvent {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    /** Type of event that triggered this notification. */
    @Column(nullable = false)
    private String eventType;

    /** ID of the entity that triggered the event e.g. payment ID. */
    @Column(nullable = false)
    private String entityId;

    /** Email address to send the notification to. */
    @Column(nullable = false)
    private String recipientEmail;

    /** Notification message content. */
    @Column(nullable = false, length = 1000)
    private String message;

    /** Current status of the notification. */
    @Column(nullable = false)
    private String status;

    /** Number of times delivery was attempted. */
    @Column(nullable = false)
    private int retryCount = 0;

    /** Timestamp when the event was created. */
    @Column(updatable = false)
    private LocalDateTime createdAt;

    /** Timestamp when the notification was processed. */
    private LocalDateTime processedAt;

    @PrePersist
    protected void onCreate() {
        createdAt = LocalDateTime.now();
        if (status == null) status = "PENDING";
    }
}