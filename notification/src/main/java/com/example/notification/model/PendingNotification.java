package com.example.notification.model;

import java.util.UUID;

public record PendingNotification(UUID eventId, String toEmail, String subject, String body, int attempts) {
}