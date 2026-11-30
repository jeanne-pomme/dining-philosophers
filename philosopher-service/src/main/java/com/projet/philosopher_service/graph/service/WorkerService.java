package com.projet.philosopher_service.graph.service;

import org.springframework.stereotype.Service;

import com.projet.philosopher_service.graph.model.Edge;
import com.projet.philosopher_service.graph.model.GraphTask;
import com.projet.philosopher_service.graph.model.GraphResult;
import com.projet.philosopher_service.graph.model.ReachabilityTask;
import com.projet.philosopher_service.graph.model.ReachabilityResult;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.HashSet;

@Service
public class WorkerService {

    public GraphResult executeTask(GraphTask task) { //recoit la tache et retourne un graphresult 

        Map<String, Integer> degrees = new HashMap<>(); //un noeud à son degres

        for (Edge edge : task.edges()) {

            degrees.merge(edge.source(), 1, Integer::sum); //si le noeud est nv alors ajouter sinon +1 à sa val 

            degrees.merge(edge.target(), 1, Integer::sum);
        }

        return new GraphResult(task.taskId(), degrees);
    }
    
    public ReachabilityResult executeReachabilityTask(
            ReachabilityTask task) {

        Set<String> reachableNodes = new HashSet<>();

        for (Edge edge : task.edges()) {

            if (task.frontier().contains(edge.source())) {

                reachableNodes.add(edge.target());
            }
        }

        return new ReachabilityResult(
            task.taskId(),
            reachableNodes
        );
    }
}