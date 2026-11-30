package com.projet.philosopher_service.graph.model;

import java.util.Set; 

public record ReachabilityResult(
	    String taskId,
	    Set<String> reachableNodes
	) {
	}
