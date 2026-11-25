package com.example.notification.service;

import com.example.notification.model.NewNotification;
import com.example.notification.repository.NotificationRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

@Service
public class NotificationService {

    private static final Logger log = LoggerFactory.getLogger(NotificationService.class);

    private final NotificationRepository notifications;

    public NotificationService(NotificationRepository notifications) {
        this.notifications = notifications;
    }

    @Transactional
    public void onOrderConfirmed(UUID eventId, UUID orderId, UUID customerId, String email, String total) {
        register(eventId, "ORDER_CONFIRMED", orderId, customerId, email,
                "Pedido confirmado",
                "Seu pedido %s foi confirmado. Total: R$ %s.".formatted(orderId, total));
    }

    @Transactional
    public void onOrderCancelled(UUID eventId, UUID orderId, UUID customerId, String email, String reason) {
        register(eventId, "ORDER_CANCELLED", orderId, customerId, email,
                "Pedido cancelado",
                "Seu pedido %s foi cancelado. Motivo: %s".formatted(orderId, reason));
    }

    private void register(UUID eventId, String type, UUID orderId, UUID customerId, String email, String subject, String body) {
        // Cliente sem e-mail não é erro técnico: não adianta o Kafka reentregar.
        // Registramos como FAILED, visível no banco, e seguimos.
        NewNotification notification = new NewNotification(eventId, orderId, customerId, type,
                email, subject, body,
                email != null ? "PENDING" : "FAILED",
                email != null ? null : "Cliente sem e-mail cadastrado");

        if (notifications.insertIfAbsent(notification)) {
            log.info("Notificação {} registrada para o pedido {} ({})", type, orderId, notification.status());
        } else {
            log.info("Evento {} já registrado; ignorando (entrega duplicada)", eventId);
        }
    }
}