package com.projet.philosopher_service.graph.model;

import java.util.Map;

public record GraphResult(
    String taskId,
    Map<String, Integer> degrees
) {
}