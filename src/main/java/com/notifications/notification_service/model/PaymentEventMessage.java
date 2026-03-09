package com.notifications.notification_service.model;

import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.AllArgsConstructor;

/**
 * Represents a payment event message published to Kafka.
 * This is the contract between the producer and consumer.
 * When a payment status changes, this object is serialized
 * to JSON and sent to the 'payment-notifications' Kafka topic.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class PaymentEventMessage {

    /** Unique identifier of the payment. */
    private String paymentId;

    /** Email of the payer to send notification to. */
    private String payerEmail;

    /** Name of the payer. */
    private String payerName;

    /** Payment amount. */
    private String amount;

    /** Currency code e.g. USD, EUR. */
    private String currency;

    /** New status of the payment e.g. COMPLETED, FAILED, REFUNDED. */
    private String status;

    /** Type of event e.g. PAYMENT_COMPLETED, PAYMENT_FAILED. */
    private String eventType;
}