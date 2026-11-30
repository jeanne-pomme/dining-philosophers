package com.projet.philosopher_service.graph.controller;

import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;

import com.projet.philosopher_service.graph.model.GraphTask;
import com.projet.philosopher_service.graph.model.GraphResult;
import com.projet.philosopher_service.graph.service.WorkerService;
import com.projet.philosopher_service.graph.model.ReachabilityTask;
import com.projet.philosopher_service.graph.model.ReachabilityResult;

@RestController
@RequestMapping("/worker")
public class WorkerController {

    private final WorkerService workerService;

    public WorkerController(WorkerService workerService) {
        this.workerService = workerService;
    }

    @PostMapping("/compute")
    public GraphResult compute(@RequestBody GraphTask task) {

        return workerService.executeTask(task);
    }
    
    @PostMapping("/reachability")
    public ReachabilityResult computeReachability(
            @RequestBody ReachabilityTask task) {

        return workerService.executeReachabilityTask(task);
    }
    
}
