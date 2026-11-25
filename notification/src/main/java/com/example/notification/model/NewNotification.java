package com.example.notification.model;

import java.util.UUID;

public record NewNotification(UUID eventId, UUID orderId, UUID customerId, String type,
                              String toEmail, String subject, String body,
                              String status, String lastError) {
}