package com.projet.philosopher_service;

import jakarta.annotation.PostConstruct;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestTemplate;

import java.util.*;
import java.util.concurrent.atomic.AtomicLong;

@Service
public class TokenProtocolService {

    @Value("${philosopher.id:0}")
    private int id;

    @Value("${philosopher.total:5}")
    private int totalPhilosophers;
    
    @Value("${philosopher.peer.urls}")
    private List<String> peerUrls;

    private final RestTemplate restTemplate = new RestTemplate();
    private final AtomicLong logicalClock = new AtomicLong(0);

    // Jetons actuellement détenus par ce philosophe
    private final Set<Integer> ownedTokens = new HashSet<>();

    // File de priorité des demandes (plus petit timestamp, puis plus petit id)
    private final PriorityQueue<TokenRequest> pendingRequests = new PriorityQueue<>(
            Comparator.comparingLong(TokenRequest::timestamp)
                      .thenComparingInt(TokenRequest::philosopherId)
    );

    private String state = "THINKING"; // THINKING, HUNGRY, EATING
    private long myRequestTimestamp = Long.MAX_VALUE;

    public record TokenRequest(int philosopherId, long timestamp) {}
    public record TokenTransfer(int tokenId, int fromId, long logicalClock) {}

    @PostConstruct
    public void init() {
        // Chaque philosophe Pi gère initialement le jeton Fi
        ownedTokens.add(id);
    }

    public long tickClock() {
        return logicalClock.incrementAndGet();
    }

    public synchronized void updateClock(long receivedClock) {
        logicalClock.set(Math.max(logicalClock.get(), receivedClock) + 1);
    }

    // 1. Le philosophe local veut manger : diffusion de la demande à tous les pairs
    private String getPeerUrl(int peerId) {
        return peerUrls.get(peerId);
    }
    
    public void requestTwoTokens() throws InterruptedException {
        long reqTime;
        synchronized (this) {
            state = "HUNGRY";
            reqTime = tickClock();
            myRequestTimestamp = reqTime;
            // Si on a déjà 2 jetons (ex: reçus d'avance), on peut manger directement
            if (ownedTokens.size() >= 2) {
                state = "EATING";
                return;
            }
        }

        TokenRequest request = new TokenRequest(id, reqTime);
        for (int peerId = 0; peerId < totalPhilosophers; peerId++) {
            if (peerId == id) continue;
           
            try {
                restTemplate.postForEntity(
                		getPeerUrl(peerId) + "/tokens/request",
                        request,
                        Void.class
                );
            } catch (Exception e) {
                // Le pair n'est pas encore démarré ; une retransmission périodique gérera le cas
            }
        }

        // Attente active/passive jusqu'à possession de 2 jetons
        long lastRetry = System.currentTimeMillis();
        synchronized (this) {
            while (ownedTokens.size() < 2) {
                wait(300); // Réveil sur réception d'un jeton ou timeout de retransmission
                if (ownedTokens.size() < 2 && System.currentTimeMillis() - lastRetry > 1000) {
                    lastRetry = System.currentTimeMillis();
                    retransmitRequest(request);
                }
            }
            state = "EATING";
            // Nettoie notre propre demande si elle était présente
            pendingRequests.removeIf(r -> r.philosopherId() == id);
        }
    }

    private void retransmitRequest(TokenRequest request) {
        for (int peerId = 0; peerId < totalPhilosophers; peerId++) {
            if (peerId == id) continue;
            try {
                restTemplate.postForEntity(
                		getPeerUrl(peerId) + "/tokens/request",
                        request,
                        Void.class
                );
            } catch (Exception ignored) {}
        }
    }

    // 2. Réception d'une demande d'un autre philosophe
    public synchronized void onReceiveRequest(TokenRequest req) {
        updateClock(req.timestamp());

        // Évite les doublons en cas de retransmission
        pendingRequests.removeIf(r -> r.philosopherId() == req.philosopherId());
        pendingRequests.add(req);

        evaluateAndTransferTokens();
    }

    // 3. Réception d'un jeton envoyé par un pair
    public synchronized void onReceiveToken(TokenTransfer transfer) {
        updateClock(transfer.logicalClock());
        ownedTokens.add(transfer.tokenId());
        System.out.printf("[P%d] Jeton #%d reçu de P%d (total détenu: %s)%n",
                id, transfer.tokenId(), transfer.fromId(), ownedTokens);

        if ("HUNGRY".equals(state) && ownedTokens.size() >= 2) {
            notifyAll(); // Débloque requestTwoTokens()
        } else {
            // Si on n'en a plus besoin (ex: on a déjà fini de manger), on le retransmet
            evaluateAndTransferTokens();
        }
    }

    // 4. Fin du repas : libération des fourchettes et distribution aux demandeurs
    public synchronized void releaseTokensAfterEating() {
        state = "THINKING";
        myRequestTimestamp = Long.MAX_VALUE;
        evaluateAndTransferTokens();
    }

    // Logique de décision de transfert de jeton
    private void evaluateAndTransferTokens() {
        if ("EATING".equals(state)) {
            return; // Intouchable pendant le repas
        }

        while (!ownedTokens.isEmpty() && !pendingRequests.isEmpty()) {
            TokenRequest highestPriority = pendingRequests.peek();

            // Si je suis HUNGRY, je ne cède un jeton que si le demandeur est plus prioritaire que moi
            if ("HUNGRY".equals(state)) {
                boolean peerHasPriority = highestPriority.timestamp() < myRequestTimestamp
                        || (highestPriority.timestamp() == myRequestTimestamp && highestPriority.philosopherId() < id);
                if (!peerHasPriority) {
                    break;
                }
            }

            // On prélève un jeton et le demandeur le plus prioritaire
            TokenRequest target = pendingRequests.poll();
            Iterator<Integer> it = ownedTokens.iterator();
            int tokenToSend = it.next();
            it.remove();

            sendTokenAsync(target.philosopherId(), tokenToSend);
        }
    }

    private void sendTokenAsync(int targetId, int tokenId) {
        long clock = tickClock();
        TokenTransfer transfer = new TokenTransfer(tokenId, id, clock);

        // Envoi hors du verrou synchronized via un thread virtuel (Java 21+)
        Thread.startVirtualThread(() -> {
            try {
                restTemplate.postForEntity(
                		getPeerUrl(targetId) + "/tokens/grant",
                        transfer,
                        Void.class
                );
                System.out.printf("[P%d] Jeton #%d transféré à P%d%n", id, tokenId, targetId);
            } catch (Exception e) {
                // En cas d'échec réseau, on récupère le jeton pour ne jamais le perdre
                synchronized (TokenProtocolService.this) {
                    ownedTokens.add(tokenId);
                }
            }
        });
    }
}