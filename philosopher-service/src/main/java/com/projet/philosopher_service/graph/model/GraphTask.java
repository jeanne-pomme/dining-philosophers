package com.projet.philosopher_service.graph.model;

import java.util.List;

public record GraphTask(
    String taskId,
    List<Edge> edges
) {
}