package com.projet.philosopher_service;

import org.springframework.beans.factory.annotation.Value;

import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestTemplate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Random;
import java.util.concurrent.atomic.AtomicLong;
import com.projet.philosopher_service.kafka.KafkaEventProducer;
import tools.jackson.databind.json.JsonMapper;


@SpringBootApplication
public class PhilosopherServiceApplication implements CommandLineRunner {
	private static final Logger logger =
	        LoggerFactory.getLogger(PhilosopherServiceApplication.class);

    public static void main(String[] args) {
        SpringApplication.run(PhilosopherServiceApplication.class, args);
    }

    @Value("${philosopher.id:0}")
    private int id;

    @Value("${philosopher.total:5}")
    private int totalPhilosophers;

    @Value("${philosopher.mode:spoiled}")
    private String mode;
    
    @Value("${supervisor.url}")
    private String supervisorUrl;

    @Value("${monitor.url}")
    private String monitorUrl;
    
    @Value("${monitor.transport:http}")
    private String monitorTransport;

    private final KafkaEventProducer kafkaEventProducer;

    private final JsonMapper jsonMapper;

    private final AtomicLong logicalClock = new AtomicLong(0);
    private final RestTemplate restTemplate = new RestTemplate();
    private final Random random = new Random();
    private final TokenProtocolService tokenProtocolService;
    private final ZooKeeperForkService zooKeeperForkService;
    public record PhilosopherEvent(int philosopherId, String state, long logicalClock, long timestamp) {}
    public record ForkPairRequest(int philosopherId, int leftFork, int rightFork) {}
    
    @Override
    public void run(String... args) {

        Thread simulationThread = new Thread(() -> {
            try {
                simulateDinner();

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                logger.warn("Simulation du philosophe {} interrompue", id);

            } catch (Exception e) {
                logger.error("Erreur critique du philosophe {}", id, e);
                System.exit(1);
            }
        }, "philosopher-simulation-" + id);

        simulationThread.start();

        logger.info("Thread de simulation du philosophe {} lance", id);
    }

    private void simulateDinner() throws Exception {

        Thread.sleep(2000);

        logger.info("Philosophe {} demarre en mode [{}]", id, mode);

        while (true) {

            Thread.sleep(random.nextInt(500, 1500));

            sendEvent("HUNGRY");

            if ("supervised".equalsIgnoreCase(mode)) {
                acquireForksNaively();

            } else if ("pair".equalsIgnoreCase(mode)) {
                acquireForksAsPair();

            } else if ("token".equalsIgnoreCase(mode)) {
                tokenProtocolService.requestTwoTokens();

            } else if ("zookeeper".equalsIgnoreCase(mode)) {
                zooKeeperForkService.acquireForks();
            }

            sendEvent("EATING");

            Thread.sleep(random.nextInt(500, 1000));

            if ("supervised".equalsIgnoreCase(mode)
                    || "pair".equalsIgnoreCase(mode)) {

                releaseForks();

            } else if ("token".equalsIgnoreCase(mode)) {

                tokenProtocolService.releaseTokensAfterEating();

            } else if ("zookeeper".equalsIgnoreCase(mode)) {

                zooKeeperForkService.releaseForks();
            }

            sendEvent("DONE");
        }
    }
    private void sendEvent(String state) {

        long clock = logicalClock.incrementAndGet();

        var event = new PhilosopherEvent(
                id,
                state,
                clock,
                System.currentTimeMillis()
        );

        try {
            if ("kafka".equalsIgnoreCase(monitorTransport)) {

                String eventJson = jsonMapper.writeValueAsString(event);

                kafkaEventProducer.sendEvent(id, eventJson);

            } else {

                restTemplate.postForObject(
                        monitorUrl + "/events",
                        event,
                        Void.class
                );
            }

        } catch (Exception e) {
            logger.error(
                    "Erreur envoi evenement du philosophe {} : {}",
                    id, state, e
            );
        }
    }

    private void acquireForksNaively() throws InterruptedException {
        int leftFork = id;
        int rightFork = (id + 1) % totalPhilosophers;

        while (!tryGetFork(leftFork)) Thread.sleep(50);
        System.out.println("Philosophe " + id + " a pris fourchette gauche (" + leftFork + ")");

        while (!tryGetFork(rightFork)) Thread.sleep(50);
        System.out.println("Philosophe " + id + " a pris fourchette droite (" + rightFork + ")");
    }

    private void acquireForksAsPair() throws InterruptedException {
    int leftFork = id;
    int rightFork = (id + 1) % totalPhilosophers;

    ForkPairRequest request = new ForkPairRequest(id, leftFork, rightFork);

    while (true) {
        try {
            restTemplate.postForEntity(
            		supervisorUrl + "/forks/acquire-pair",
                    request,
                    String.class
            );

            System.out.println("Philosophe " + id
                    + " a obtenu les deux fourchettes ("
                    + leftFork + " et " + rightFork + ")");
            return;

        } catch (HttpClientErrorException.Conflict e) {
            Thread.sleep(50);
        }
    }
}

    private boolean tryGetFork(int forkId) {
    	String baseUrl = supervisorUrl + "/forks/" + forkId;
        Boolean available = restTemplate.getForObject(baseUrl + "/available", Boolean.class);
        if (Boolean.TRUE.equals(available)) {
            try {
                restTemplate.postForEntity(baseUrl + "/acquire", null, String.class);
                return true;
            } catch (HttpClientErrorException.Conflict e) {
                return false;
            }
        }
        return false;
    }

    private void releaseForks() {
        int leftFork = id;
        int rightFork = (id + 1) % totalPhilosophers;
        restTemplate.postForEntity(supervisorUrl + "/forks/" + leftFork + "/release", null, Void.class);
        restTemplate.postForEntity(supervisorUrl + "/forks/" + rightFork + "/release", null, Void.class);
    }

    

    public PhilosopherServiceApplication(
            TokenProtocolService tokenProtocolService,
            ZooKeeperForkService zooKeeperForkService,
            KafkaEventProducer kafkaEventProducer,
            JsonMapper jsonMapper) {

        this.tokenProtocolService = tokenProtocolService;
        this.zooKeeperForkService = zooKeeperForkService;
        this.kafkaEventProducer = kafkaEventProducer;
        this.jsonMapper = jsonMapper;
    }
}