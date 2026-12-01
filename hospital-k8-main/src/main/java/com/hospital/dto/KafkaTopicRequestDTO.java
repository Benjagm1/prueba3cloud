package com.hospital.dto;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;

public record KafkaTopicRequestDTO(
        @NotBlank(message = "El nombre del tópico es obligatorio")
        String name,

        @Min(value = 1, message = "Debe tener al menos 1 partición")
        Integer partitions,

        @Min(value = 1, message = "El factor de replicación debe ser al menos 1")
        Short replicationFactor,

        Long retentionMs,

        String cleanupPolicy
) {}
