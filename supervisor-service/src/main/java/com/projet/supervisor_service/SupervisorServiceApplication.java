package com.projet.supervisor_service;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@SpringBootApplication
@RestController
@RequestMapping("/forks")
public class SupervisorServiceApplication {
    public static void main(String[] args) {
        SpringApplication.run(SupervisorServiceApplication.class, args);
    }

    private final boolean[] forks = {true, true, true, true, true};
    public record ForkPairRequest(int philosopherId, int leftFork, int rightFork) {}

    @PostMapping("/acquire-pair")
    // Public synchronized pour éviter les conditions de concurrence lors de l'acquisition des fourchettes, avec verrouillage sur l'instance de la classe.
    public synchronized ResponseEntity<String> acquirePair(@RequestBody ForkPairRequest request) {

        int leftFork = request.leftFork();
        int rightFork = request.rightFork();

        // Vérifier que les deux fourchettes existent
        if (leftFork < 0 || leftFork >= forks.length
                || rightFork < 0 || rightFork >= forks.length
                || leftFork == rightFork) {
            return ResponseEntity.badRequest().body("INVALID FORKS");
        }

        // Vérifier que les deux fourchettes sont disponibles
        if (forks[leftFork] && forks[rightFork]) {

            // Fenêtre pour rendre la concurrence observable
            try {
                Thread.sleep(50);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                        .body("INTERRUPTED");
            }

            // Réserver les deux fourchettes
            forks[leftFork] = false;
            forks[rightFork] = false;

            System.out.println("[SUPERVISOR] Philosophe "
                    + request.philosopherId()
                    + " : fourchettes " + leftFork + " et " + rightFork
                    + " ATTRIBUÉES");

            return ResponseEntity.ok("ACQUIRED");
        }

        return ResponseEntity.status(HttpStatus.CONFLICT).body("BUSY");
    }

    @GetMapping("/{id}/available")
    public boolean isAvailable(@PathVariable int id) {
        return forks[id];
    }

    @PostMapping("/{id}/acquire")
    public synchronized ResponseEntity<String> acquire(@PathVariable int id) {
        if (forks[id]) {
            try { Thread.sleep(50); } catch (InterruptedException ignored) {}
            forks[id] = false;
            System.out.println("[SUPERVISOR] Fourchette " + id + " ATTRIBUÉE");
            return ResponseEntity.ok("ACQUIRED");
        }
        return ResponseEntity.status(HttpStatus.CONFLICT).body("BUSY");
    }

    @PostMapping("/{id}/release")
    public synchronized void release(@PathVariable int id) {
        forks[id] = true;
        System.out.println("[SUPERVISOR] Fourchette " + id + " LIBÉRÉE");
    }
}