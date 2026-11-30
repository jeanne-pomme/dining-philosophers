package com.projet.philosopher_service.graph.client;

import org.springframework.stereotype.Service;
import org.springframework.web.client.RestTemplate;
import org.springframework.http.client.SimpleClientHttpRequestFactory;

import com.projet.philosopher_service.graph.model.GraphTask;
import com.projet.philosopher_service.graph.model.GraphResult;
import com.projet.philosopher_service.graph.model.ReachabilityTask;
import com.projet.philosopher_service.graph.model.ReachabilityResult;

@Service
public class WorkerClient {

    private final RestTemplate restTemplate;

    public WorkerClient() {

        SimpleClientHttpRequestFactory factory =
                new SimpleClientHttpRequestFactory();

        factory.setConnectTimeout(2000); //ajout des delais de connexion
        factory.setReadTimeout(3000); //et du delai de lecture

        this.restTemplate = new RestTemplate(factory);
    }

    public GraphResult sendTask(
            String workerUrl, GraphTask task) {

        return restTemplate.postForObject(
            workerUrl + "/worker/compute",
            task,
            GraphResult.class
        );
    }
    
    public ReachabilityResult sendReachabilityTask(
            String workerUrl,
            ReachabilityTask task) {

        return restTemplate.postForObject(
            workerUrl + "/worker/reachability",
            task,
            ReachabilityResult.class
        );
    }
}