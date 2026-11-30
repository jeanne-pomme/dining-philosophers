package com.projet.philosopher_service.graph.model;

import java.util.List;
import java.util.Set;

public record ReachabilityTask (String taskId, List<Edge> edges, Set<String> frontier ){
	

}
