package com.projet.philosopher_service.graph.service;

import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClientException;

import com.projet.philosopher_service.graph.model.Graph;
import com.projet.philosopher_service.graph.model.GraphResult;
import com.projet.philosopher_service.graph.model.Edge;
import com.projet.philosopher_service.graph.model.GraphTask;
import com.projet.philosopher_service.graph.service.MasterService;
import com.projet.philosopher_service.graph.client.WorkerClient;
import com.projet.philosopher_service.graph.model.ReachabilityRequest;
import com.projet.philosopher_service.graph.model.ReachabilityTask;
import com.projet.philosopher_service.graph.model.ReachabilityResult;
import org.springframework.web.client.RestClientException;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.Map;
import java.util.HashMap;
import java.util.Set;
import java.util.HashSet;
import java.util.concurrent.CompletableFuture;



@Service
public class MasterService {

    public List<GraphTask> partitionGraph(
            Graph graph, int numberOfWorkers) { //graphe + nb workers

        if (numberOfWorkers <= 0) {
            throw new IllegalArgumentException(
                "Il faut au moins un Worker"
            );
        }

        List<List<Edge>> partitions = new ArrayList<>();

        for (int i = 0; i < numberOfWorkers; i++) {
            partitions.add(new ArrayList<>());
        }

        for (int i = 0; i < graph.edges().size(); i++) {

            int workerIndex = i % numberOfWorkers; // coeur de l'algo - 

            partitions.get(workerIndex)
                      .add(graph.edges().get(i));
        }

        List<GraphTask> tasks = new ArrayList<>();

        for (List<Edge> partition : partitions) {

            tasks.add(new GraphTask(
                UUID.randomUUID().toString(), //idd unique par tâche 
                partition
            ));
        }

        return tasks;
    }
    public Map<String, Integer> mergeResults(
            Graph graph, List<GraphResult> results) {

        Map<String, Integer> finalDegrees = new HashMap<>();

        Set<String> processedTasks = new HashSet<>(); //memorise les taches deja traitées --set collection qui ne permet pas de doublons

        for (String node : graph.nodes()) {
            finalDegrees.put(node, 0); //init tous les degres à 0 
        }

        for (GraphResult result : results) {

            if (!processedTasks.add(result.taskId())) {
                continue;
            }

            result.degrees().forEach((node, degree) -> {
                finalDegrees.merge(node, degree, Integer::sum); //parcours les degres et calcul
            });
        }

        return finalDegrees;
    }
   
    public Map<String, Integer> computeDistributed(
            Graph graph, List<String> workerUrls,
            WorkerClient workerClient) {

        List<GraphTask> tasks =
                partitionGraph(graph, workerUrls.size());

        List<CompletableFuture<GraphResult>> futures =
                new ArrayList<>();

        for (int i = 0; i < tasks.size(); i++) {

            GraphTask task = tasks.get(i);
            int initialWorker = i;

            CompletableFuture<GraphResult> future =
                    CompletableFuture.supplyAsync(() ->
                        executeWithRetry(
                            task,
                            workerUrls,
                            initialWorker,
                            workerClient
                        )
                    );

            futures.add(future);
        }

        List<GraphResult> results = new ArrayList<>();

        for (CompletableFuture<GraphResult> future : futures) {
            results.add(future.join());
        }

        return mergeResults(graph, results);
    }
    private GraphResult executeWithRetry(
            GraphTask task,
            List<String> workerUrls,
            int initialWorker,
            WorkerClient workerClient) {

        for (int attempt = 0; attempt < workerUrls.size(); attempt++) {

            int index = (initialWorker + attempt)
                    % workerUrls.size();

            String workerUrl = workerUrls.get(index);

            try {

                System.out.println("Envoi de la tâche "
                        + task.taskId() + " vers " + workerUrl);

                GraphResult result =
                        workerClient.sendTask(workerUrl, task);

                if (result == null
                        || !task.taskId().equals(result.taskId())
                        || result.degrees() == null) {

                    System.out.println("Résultat invalide");
                    continue;
                }

                System.out.println("Tâche réussie : "
                        + task.taskId());

                return result;

            } catch (RestClientException e) {

                System.out.println("Échec du Worker : "
                        + workerUrl);

                System.out.println("Nouvelle tentative...");
            }
        }

        throw new IllegalStateException(
            "Aucun Worker disponible pour la tâche "
            + task.taskId()
        );
    }
    public boolean computeReachability(
            ReachabilityRequest request,
            List<String> workerUrls,
            WorkerClient workerClient) {

        Graph graph = request.graph();

        String source = request.source();
        String target = request.target();

        if (!graph.nodes().contains(source)
                || !graph.nodes().contains(target)) {
            throw new IllegalArgumentException(
                "Sommet source ou destination inexistant"
            );
        }

        if (source.equals(target)) {
            return true;
        }

        List<GraphTask> partitions =
            partitionGraph(graph, workerUrls.size());

        Set<String> visited = new HashSet<>();
        Set<String> frontier = new HashSet<>();

        visited.add(source); //memorise les sommets deja visites
        frontier.add(source); //contient les sommets à explorer 

        while (!frontier.isEmpty()) {

            List<CompletableFuture<ReachabilityResult>> futures =
                new ArrayList<>();

            for (int i = 0; i < partitions.size(); i++) {

                ReachabilityTask task = new ReachabilityTask(
                    UUID.randomUUID().toString(),
                    partitions.get(i).edges(),
                    Set.copyOf(frontier)
                );

                int initialWorker = i;

                CompletableFuture<ReachabilityResult> future =
                    CompletableFuture.supplyAsync(
                        () -> executeReachabilityWithRetry(
                            task,
                            workerUrls,
                            initialWorker,
                            workerClient
                        )
                    );
                futures.add(future);
            }

            Set<String> nextFrontier = new HashSet<>();

            for (CompletableFuture<ReachabilityResult> future
                    : futures) {

                ReachabilityResult result = future.join();

                nextFrontier.addAll(result.reachableNodes());
            }

            if (nextFrontier.contains(target)) {
                return true;
            }

            nextFrontier.removeAll(visited);

            visited.addAll(nextFrontier);

            frontier = nextFrontier;
        }

        return false;
    }
    private ReachabilityResult executeReachabilityWithRetry(
            ReachabilityTask task,
            List<String> workerUrls,
            int initialWorker,
            WorkerClient workerClient) {

        for (int attempt = 0; attempt < workerUrls.size(); attempt++) {

            int index = (initialWorker + attempt)
                        % workerUrls.size();

            String workerUrl = workerUrls.get(index);

            try {

                System.out.println(
                    "Tache BFS " + task.taskId()
                    + " envoyee vers " + workerUrl
                );

                ReachabilityResult result =
                    workerClient.sendReachabilityTask(
                        workerUrl, task
                    );

                if (result == null
                        || !task.taskId().equals(result.taskId())
                        || result.reachableNodes() == null) {
                    continue;
                }

                return result;

            } catch (RestClientException e) {

                System.out.println(
                    "Echec du Worker : " + workerUrl
                );

                System.out.println("Nouvelle tentative BFS...");
            }
        }

        throw new IllegalStateException(
            "Aucun Worker disponible pour la tache BFS "
            + task.taskId()
        );
    }
    	
 }
    

