package com.example.notification.listener;

import com.example.events.orders.OrderCancelled;
import com.example.events.orders.OrderConfirmed;
import com.example.notification.service.NotificationService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.UUID;

@Component
public class OrderEventListener {

    private static final Logger log = LoggerFactory.getLogger(OrderEventListener.class);

    private final NotificationService service;

    public OrderEventListener(NotificationService service) {
        this.service = service;
    }

    @KafkaListener(topics = "${notification.topic}")
    public void onMessage(ConsumerRecord<String, Object> record) {
        log.info("Mensagem recebida no tópico {}: {}", record.topic(), record.value());

        switch (record.value()) {
            case OrderConfirmed e -> service.onOrderConfirmed(
                    UUID.fromString(e.getEventId()), UUID.fromString(e.getOrderId()),
                    UUID.fromString(e.getCustomerId()), e.getEmail(), e.getTotal());
            case OrderCancelled e -> service.onOrderCancelled(
                    UUID.fromString(e.getEventId()), UUID.fromString(e.getOrderId()),
                    UUID.fromString(e.getCustomerId()), e.getEmail(), e.getReason());
            case null, default -> log.debug("Tipo ignorado no tópico {}", record.topic());
        }
    }
}