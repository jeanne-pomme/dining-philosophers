package com.projet.philosopher_service;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.framework.recipes.locks.InterProcessMutex;
import org.apache.curator.retry.ExponentialBackoffRetry;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

@Service
public class ZooKeeperForkService {

    @Value("${philosopher.id:0}")
    private int id;

    @Value("${philosopher.total:5}")
    private int totalPhilosophers;

    @Value("${philosopher.mode:spoiled}")
    private String mode;

    @Value("${zookeeper.connect:localhost:2181}")
    private String zkConnectString;

    private CuratorFramework client;
    private InterProcessMutex firstLock;
    private InterProcessMutex secondLock;

    @PostConstruct
    public void init() {
        // On ne démarre le client ZooKeeper que si le mode zookeeper est activé
        if (!"zookeeper".equalsIgnoreCase(mode)) {
            return;
        }

        client = CuratorFrameworkFactory.builder()
                .connectString(zkConnectString)
                .sessionTimeoutMs(5000)
                .connectionTimeoutMs(3000)
                .retryPolicy(new ExponentialBackoffRetry(1000, 3))
                .namespace("dining-philosophers")
                .build();

        client.start();
        try {
            client.blockUntilConnected();
            System.out.printf("[ZK - P%d] Connecté à ZooKeeper (%s)%n", id, zkConnectString);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    public void acquireForks() throws Exception {
        int leftFork = id;
        int rightFork = (id + 1) % totalPhilosophers;

        // Ordre strict croissant (hiérarchie de ressources) pour garantir l'absence de deadlock
        int firstForkId = Math.min(leftFork, rightFork);
        int secondForkId = Math.max(leftFork, rightFork);

        firstLock = new InterProcessMutex(client, "/forks/fork-" + firstForkId);
        secondLock = new InterProcessMutex(client, "/forks/fork-" + secondForkId);

        firstLock.acquire();
        System.out.printf("[ZK - P%d] Verrou acquis sur fourchette %d%n", id, firstForkId);

        secondLock.acquire();
        System.out.printf("[ZK - P%d] Verrou acquis sur fourchette %d -> Peut manger !%n", id, secondForkId);
    }

    public void releaseForks() throws Exception {
        // Libération dans l'ordre inverse de l'acquisition
        if (secondLock != null && secondLock.isAcquiredInThisProcess()) {
            secondLock.release();
        }
        if (firstLock != null && firstLock.isAcquiredInThisProcess()) {
            firstLock.release();
        }
        System.out.printf("[ZK - P%d] Verrous ZooKeeper libérés%n", id);
    }

    @PreDestroy
    public void cleanup() {
        if (client != null) {
            client.close();
        }
    }
}