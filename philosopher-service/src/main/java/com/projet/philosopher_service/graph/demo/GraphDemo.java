package com.projet.philosopher_service.graph.demo;

import java.util.List;
import java.util.Set;
import java.util.ArrayList;

import com.projet.philosopher_service.graph.model.*;
import com.projet.philosopher_service.graph.service.*;


public class GraphDemo {

    public static void main(String[] args) {

        Graph graph = new Graph(
            Set.of("A", "B", "C", "D", "E"),
            List.of(
                new Edge("A", "B"),
                new Edge("A", "C"),
                new Edge("B", "C"),
                new Edge("B", "D"),
                new Edge("C", "E"),
                new Edge("D", "E")
            )
        );

        MasterService master = new MasterService();
        WorkerService worker = new WorkerService();
        
        List<GraphTask> tasks =
                master.partitionGraph(graph, 3);

        List<GraphResult> results = new ArrayList<>();

        for (GraphTask task : tasks) {

            GraphResult result = worker.executeTask(task);

            results.add(result);

            System.out.println("Aretes : " + task.edges());
            System.out.println("Degres : " + result.degrees());
            System.out.println("-------------------");
        }

        System.out.println("Resultat final : "
                + master.mergeResults(graph, results));

        // Simulation d'un resultat recu deux fois
        results.add(results.get(0));

    
        }
}
