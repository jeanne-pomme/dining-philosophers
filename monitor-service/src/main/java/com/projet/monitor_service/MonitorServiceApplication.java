package com.projet.monitor_service;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.web.bind.annotation.*;
import org.springframework.kafka.annotation.KafkaListener;

import tools.jackson.databind.json.JsonMapper;

import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

@SpringBootApplication
@RestController
public class MonitorServiceApplication {

    private final JsonMapper jsonMapper;

    public MonitorServiceApplication(JsonMapper jsonMapper) {
        this.jsonMapper = jsonMapper;
    }

    public static void main(String[] args) {
        SpringApplication.run(
            MonitorServiceApplication.class, args
        );
    }

    public record PhilosopherEvent(
        int philosopherId,
        String state,
        long logicalClock,
        long timestamp
    ) {}

    private final List<PhilosopherEvent> events =
        new CopyOnWriteArrayList<>();

    // Reception HTTP
    @PostMapping("/events")
    public void receiveEvent(@RequestBody PhilosopherEvent event) {

        events.add(event);

        System.out.printf(
            "[MONITOR] Philosophe %d -> %s (Horloge: %d)%n",
            event.philosopherId(),
            event.state(),
            event.logicalClock()
        );
    }

    // Reception Kafka
    @KafkaListener(
        topics = "philosopher-events",
        groupId = "monitor-service",
        autoStartup = "${monitor.kafka.enabled:false}"
    )
    public void receiveKafkaEvent(String message) {

        PhilosopherEvent event = jsonMapper.readValue(
            message,
            PhilosopherEvent.class
        );

        System.out.println("[KAFKA] Evenement recu : " + message);

        receiveEvent(event);
    }

    // Consultation du tableau de bord
    @GetMapping("/dashboard")
    public List<PhilosopherEvent> getDashboard() {

        return events.stream()
            .sorted(
                Comparator.comparingInt(
                    PhilosopherEvent::philosopherId
                ).thenComparingLong(
                    PhilosopherEvent::logicalClock
                )
            )
            .toList();
    }
}