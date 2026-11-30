package com.projet.philosopher_service.graph.model;

public record ReachabilityRequest (
		Graph graph,
		String source,
		String target
) {
}
