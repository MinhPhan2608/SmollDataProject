package com.demo.coordinator.consumer;

import com.demo.coordinator.sse.AlertSseService;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class AlertKafkaConsumer {
    private final AlertSseService sseService;

    public AlertKafkaConsumer(AlertSseService sseService) {
        this.sseService = sseService;
    }

    @KafkaListener(topics = "maritime-alerts", groupId = "spring-boot-sse-alerts")
    public void onAlertReceived(String alertJson) {
        sseService.broadcastAlert(alertJson);
    }
}