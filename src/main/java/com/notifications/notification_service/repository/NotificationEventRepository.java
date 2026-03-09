package com.notifications.notification_service.repository;

import com.notifications.notification_service.model.NotificationEvent;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;
import java.util.List;

/**
 * Repository for NotificationEvent data access.
 * Provides standard CRUD plus notification-specific queries.
 */
@Repository
public interface NotificationEventRepository extends JpaRepository<NotificationEvent, Long> {

    /** Find all notifications by status e.g. PENDING, DELIVERED, FAILED. */
    List<NotificationEvent> findByStatus(String status);

    /** Find all notifications sent to a specific email. */
    List<NotificationEvent> findByRecipientEmail(String email);

    /** Find all notifications for a specific entity e.g. payment ID. */
    List<NotificationEvent> findByEntityId(String entityId);
}