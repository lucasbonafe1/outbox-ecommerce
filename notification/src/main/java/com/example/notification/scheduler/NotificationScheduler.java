package com.example.notification.scheduler;

import com.example.notification.service.NotificationSender;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class NotificationScheduler {

    private final NotificationSender sender;

    public NotificationScheduler(NotificationSender sender) {
        this.sender = sender;
    }

    @Scheduled(fixedDelayString = "${notification.sender.interval-ms}")
    public void run() {
        int processed = 0;
        while (processed < 50 && sender.sendNext()) {
            processed++;
        }
    }
}