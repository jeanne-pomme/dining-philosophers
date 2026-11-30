package com.projet.philosopher_service.graph.controller;

import java.util.List;
import java.util.Map;

import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.http.HttpStatus;
import org.springframework.beans.factory.annotation.Value;

import com.projet.philosopher_service.graph.model.Graph;
import com.projet.philosopher_service.graph.service.MasterService;
import com.projet.philosopher_service.graph.client.WorkerClient;
import com.projet.philosopher_service.graph.model.ReachabilityRequest;

@RestController
@RequestMapping("/master")
public class MasterController {

    private final MasterService masterService;
    private final WorkerClient workerClient;
    
    @Value("${graph.worker.urls}")
    private List<String> allWorkerUrls;

    public MasterController(MasterService masterService,
                            WorkerClient workerClient) {
        this.masterService = masterService;
        this.workerClient = workerClient;
    }

    @PostMapping("/compute")
    public Map<String, Integer> compute(
            @RequestBody Graph graph,
            @RequestParam(value = "workers", defaultValue = "4")
            int workers) {

        if (workers < 1 || workers > allWorkerUrls.size()) {
            throw new ResponseStatusException(
                HttpStatus.BAD_REQUEST,
                "Le nombre de Workers doit être compris entre 1 et 4"
            );
        }

        List<String> workerUrls =
            allWorkerUrls.subList(0, workers);

        return masterService.computeDistributed(
            graph, workerUrls, workerClient
        );
    }
    @PostMapping("/reachability")
    public Map<String, Boolean> reachability(
            @RequestBody ReachabilityRequest request,
            @RequestParam(value = "workers", defaultValue = "4")
            int workers) {

    

        if (workers < 1 || workers > allWorkerUrls.size()) {
            throw new ResponseStatusException(
                HttpStatus.BAD_REQUEST,
                "Le nombre de Workers doit etre compris entre 1 et 4"
            );
        }

        List<String> workerUrls =
            allWorkerUrls.subList(0, workers);

        boolean reachable = masterService.computeReachability(
            request,
            workerUrls,
            workerClient
        );

        return Map.of("reachable", reachable);
    }
}