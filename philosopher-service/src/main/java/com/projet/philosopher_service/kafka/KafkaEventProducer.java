package com.projet.philosopher_service.kafka;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class KafkaEventProducer {

    private final KafkaTemplate<String, String> kafkaTemplate;

    public KafkaEventProducer(
            KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void sendEvent(int philosopherId, String eventJson) {

        kafkaTemplate.send(
            "philosopher-events",
            String.valueOf(philosopherId),
            eventJson
        ).whenComplete((result, exception) -> {

            if (exception != null) {
                System.err.println(
                    "Erreur Kafka : " + exception.getMessage()
                );
            } else {
                System.out.println(
                    "Evenement Kafka publie : " + eventJson
                );
            }
        });
    }
}