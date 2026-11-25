package com.example.notification.service;

import com.example.notification.model.PendingNotification;
import com.example.notification.repository.NotificationRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.mail.MailException;
import org.springframework.mail.SimpleMailMessage;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Optional;

@Service
public class NotificationSender {

    private static final Logger log = LoggerFactory.getLogger(NotificationSender.class);

    private final NotificationRepository notifications;
    private final JavaMailSender mailSender;
    private final String from;
    private final int maxAttempts;

    public NotificationSender(NotificationRepository notifications, JavaMailSender mailSender,
                              @Value("${notification.from}") String from,
                              @Value("${notification.max-attempts}") int maxAttempts) {
        this.notifications = notifications;
        this.mailSender = mailSender;
        this.from = from;
        this.maxAttempts = maxAttempts;
    }

    /** Processa UMA notificação vencida. Devolve false quando não há nenhuma. */
    @Transactional
    public boolean sendNext() {
        Optional<PendingNotification> next = notifications.lockNextDue();
        if (next.isEmpty()) {
            return false;
        }

        PendingNotification n = next.get();
        try {
            SimpleMailMessage message = new SimpleMailMessage();
            message.setFrom(from);
            message.setTo(n.toEmail());
            message.setSubject(n.subject());
            message.setText(n.body());
            mailSender.send(message);

            notifications.markSent(n.eventId());
            log.info("E-mail enviado para {} (evento {})", n.toEmail(), n.eventId());
        } catch (MailException e) {
            String reason = String.valueOf(e.getMessage());
            notifications.recordFailure(n.eventId(), reason.length() > 500 ? reason.substring(0, 500) : reason, maxAttempts);
            log.warn("Falha ao enviar o evento {} (tentativa {}): {}", n.eventId(), n.attempts() + 1, reason);
        }
        return true;
    }
}