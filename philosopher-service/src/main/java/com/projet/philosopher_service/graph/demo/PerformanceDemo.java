package com.projet.philosopher_service.graph.demo;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.Random;
import java.util.Map;
import java.util.HashMap;

import org.springframework.web.client.RestTemplate;

import com.projet.philosopher_service.graph.model.Edge;
import com.projet.philosopher_service.graph.model.Graph;

public class PerformanceDemo {

    public static Graph generateGraph(int numberOfNodes,
                                      int numberOfEdges) {

        Set<String> nodes = new HashSet<>();
        List<Edge> edges = new ArrayList<>();

        Random random = new Random(42);

        for (int i = 0; i < numberOfNodes; i++) {
            nodes.add("N" + i);
        }

        for (int i = 0; i < numberOfEdges; i++) {

            String source = "N" + random.nextInt(numberOfNodes);
            String target = "N" + random.nextInt(numberOfNodes);

            edges.add(new Edge(source, target));
        }

        return new Graph(nodes, edges);
    }

    public static void main(String[] args) {

        RestTemplate restTemplate = new RestTemplate();

        int[] graphSizes = {1000, 10000, 100000};
        int repetitions = 5;

        for (int size : graphSizes) {

            Graph graph = generateGraph(size / 10, size);

            Map<String, Integer> expected = new HashMap<>();

            for (String node : graph.nodes()) {
                expected.put(node, 0);
            }

            for (Edge edge : graph.edges()) {
                expected.merge(edge.source(), 1, Integer::sum);
                expected.merge(edge.target(), 1, Integer::sum);
            }

            System.out.println("\nGraphe : " + size + " aretes");

            for (int workers = 1; workers <= 4; workers++) {

                String url =
                    "http://127.0.0.1:8082/master/compute?workers="
                    + workers;

                double totalTime = 0;

                // Requete de chauffe, non chronometree
                restTemplate.postForObject(url, graph, Map.class);

                for (int i = 0; i < repetitions; i++) {

                    long start = System.nanoTime();

                    Map<?, ?> result = restTemplate.postForObject(
                        url, graph, Map.class
                    );

                    long end = System.nanoTime();

                    if (!expected.equals(result)) {
                        throw new IllegalStateException(
                            "Resultat incorrect"
                        );
                    }

                    totalTime += (end - start) / 1_000_000.0;
                }

                double average = totalTime / repetitions;

                System.out.printf(
                    "%d Worker(s) : %.2f ms%n",
                    workers, average
                );
            }
        }
    }
}