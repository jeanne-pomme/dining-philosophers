package com.projet.philosopher_service.graph.model;

import java.util.Set;
import java.util.List;

public record Graph(
	    Set<String> nodes,
	    List<Edge> edges
	) {
}