package com.example.notification.repository;

import com.example.notification.model.NewNotification;
import com.example.notification.model.PendingNotification;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.util.Optional;
import java.util.UUID;

@Repository
public class NotificationRepository {

    private final JdbcClient jdbc;

    public NotificationRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /** true = notificação nova; false = esse eventId já tinha sido registrado (entrega duplicada). */
    public boolean insertIfAbsent(NewNotification n) {
        return jdbc.sql("""
                INSERT INTO notifications
                    (event_id, order_id, customer_id, type, to_email, subject, body, status, last_error)
                VALUES
                    (:eventId, :orderId, :customerId, :type, :toEmail, :subject, :body, :status, :lastError)
                ON CONFLICT (event_id) DO NOTHING
                """)
                .param("eventId", n.eventId())
                .param("orderId", n.orderId())
                .param("customerId", n.customerId())
                .param("type", n.type())
                .param("toEmail", n.toEmail())
                .param("subject", n.subject())
                .param("body", n.body())
                .param("status", n.status())
                .param("lastError", n.lastError())
                .update() == 1;
    }

    /** Trava UMA notificação vencida. Quem chegar junto pula esta e pega a próxima. */
    public Optional<PendingNotification> lockNextDue() {
        return jdbc.sql("""
                SELECT event_id, to_email, subject, body, attempts
                FROM notifications
                WHERE status = 'PENDING' AND next_attempt_at <= now()
                ORDER BY created_at
                LIMIT 1
                FOR UPDATE SKIP LOCKED
                """)
                .query((rs, n) -> new PendingNotification(
                        rs.getObject("event_id", UUID.class),
                        rs.getString("to_email"),
                        rs.getString("subject"),
                        rs.getString("body"),
                        rs.getInt("attempts")))
                .optional();
    }

    public void markSent(UUID eventId) {
        jdbc.sql("UPDATE notifications SET status = 'SENT', sent_at = now(), attempts = attempts + 1 WHERE event_id = :id")
                .param("id", eventId)
                .update();
    }

    /** Soma a tentativa, agenda a próxima com espera crescente (5 s, 10 s, 20 s... até 5 min) e desiste no limite. */
    public void recordFailure(UUID eventId, String error, int maxAttempts) {
        jdbc.sql("""
                UPDATE notifications
                SET attempts        = attempts + 1,
                    last_error      = :error,
                    status          = CASE WHEN attempts + 1 >= :maxAttempts THEN 'FAILED' ELSE 'PENDING' END,
                    next_attempt_at = now() + (LEAST(300, 5 * power(2, attempts)) * interval '1 second')
                WHERE event_id = :id
                """)
                .param("id", eventId)
                .param("error", error)
                .param("maxAttempts", maxAttempts)
                .update();
    }
}