
package com.projet.supervisor_service;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

@SpringBootTest
@AutoConfigureMockMvc
class SupervisorServiceApplicationTests {

    @Autowired
    private MockMvc mockMvc;

    @Test
    void contextLoads() {
    }

    @Test
    void shouldReturnAvailableFork() throws Exception {
        mockMvc.perform(post("/forks/0/release"));

        mockMvc.perform(get("/forks/0/available"))
                .andExpect(status().isOk())
                .andExpect(content().string("true"));
    }

    @Test
    void shouldAcquireAvailableFork() throws Exception {
        mockMvc.perform(post("/forks/0/release"));

        mockMvc.perform(post("/forks/0/acquire"))
                .andExpect(status().isOk())
                .andExpect(content().string("ACQUIRED"));

        mockMvc.perform(post("/forks/0/release"));
    }

    @Test
    void shouldRefuseAlreadyAcquiredFork() throws Exception {
        mockMvc.perform(post("/forks/1/release"));

        mockMvc.perform(post("/forks/1/acquire"))
                .andExpect(status().isOk());

        mockMvc.perform(post("/forks/1/acquire"))
                .andExpect(status().isConflict())
                .andExpect(content().string("BUSY"));

        mockMvc.perform(post("/forks/1/release"));
    }

    @Test
    void shouldReleaseFork() throws Exception {
        mockMvc.perform(post("/forks/2/release"));

        mockMvc.perform(post("/forks/2/acquire"))
                .andExpect(status().isOk());

        mockMvc.perform(post("/forks/2/release"))
                .andExpect(status().isOk());

        mockMvc.perform(get("/forks/2/available"))
                .andExpect(status().isOk())
                .andExpect(content().string("true"));
    }

        /*
     * Depuis que la méthode acquire() du superviseur est synchronisée,
     * ce test vérifie qu'une seule acquisition individuelle réussit
     * lorsqu'un même fork est demandé simultanément.
     *
     * Il ne démontre donc plus la race condition
     * de la section 3.1, qui était observable avant l'ajout de synchronized.
    
     */

    @Test
    void shouldPreventConcurrentIndividualAcquisition() throws Exception {

        ExecutorService executor = Executors.newFixedThreadPool(2);

        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);

        mockMvc.perform(post("/forks/3/release"));

        try {
            Future<Integer> philosopher1 = executor.submit(() -> {
                ready.countDown();
                start.await();

                return mockMvc.perform(post("/forks/3/acquire"))
                        .andReturn()
                        .getResponse()
                        .getStatus();
            });

            Future<Integer> philosopher2 = executor.submit(() -> {
                ready.countDown();
                start.await();

                return mockMvc.perform(post("/forks/3/acquire"))
                        .andReturn()
                        .getResponse()
                        .getStatus();
            });

            assertTrue(ready.await(5, TimeUnit.SECONDS));

            start.countDown();

            int result1 = philosopher1.get(5, TimeUnit.SECONDS);
            int result2 = philosopher2.get(5, TimeUnit.SECONDS);

            System.out.println("Résultat philosophe 1 : " + result1);
            System.out.println("Résultat philosophe 2 : " + result2);

            assertTrue(
                    (result1 == 200 && result2 == 409)
                    || (result1 == 409 && result2 == 200)
            );

        } finally {
            mockMvc.perform(post("/forks/3/release"));
            executor.shutdownNow();
        }
    }

    @Test
    void shouldPreventConcurrentPairAcquisition() throws Exception {

        ExecutorService executor = Executors.newFixedThreadPool(2);

        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);

        mockMvc.perform(post("/forks/0/release"));
        mockMvc.perform(post("/forks/1/release"));
        mockMvc.perform(post("/forks/2/release"));

        try {
            Future<Integer> philosopher1 = executor.submit(() -> {
                ready.countDown();
                start.await();

                return mockMvc.perform(post("/forks/acquire-pair")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                    "philosopherId": 0,
                                    "leftFork": 0,
                                    "rightFork": 1
                                }
                                """))
                        .andReturn()
                        .getResponse()
                        .getStatus();
            });

            Future<Integer> philosopher2 = executor.submit(() -> {
                ready.countDown();
                start.await();

                return mockMvc.perform(post("/forks/acquire-pair")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                    "philosopherId": 1,
                                    "leftFork": 1,
                                    "rightFork": 2
                                }
                                """))
                        .andReturn()
                        .getResponse()
                        .getStatus();
            });

            assertTrue(ready.await(5, TimeUnit.SECONDS));

            start.countDown();

            int result1 = philosopher1.get(5, TimeUnit.SECONDS);
            int result2 = philosopher2.get(5, TimeUnit.SECONDS);

            System.out.println("Résultat philosophe 0 : " + result1);
            System.out.println("Résultat philosophe 1 : " + result2);

            assertTrue(
                    (result1 == 200 && result2 == 409)
                    || (result1 == 409 && result2 == 200)
            );

        } finally {
            mockMvc.perform(post("/forks/0/release"));
            mockMvc.perform(post("/forks/1/release"));
            mockMvc.perform(post("/forks/2/release"));

            executor.shutdownNow();
        }
    }
}
