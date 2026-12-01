package com.hospital.dto;

import jakarta.validation.constraints.Min;

public record KafkaTopicConfigUpdateDTO(
        Long retentionMs,
        String cleanupPolicy,
        @Min(value = 1, message = "El número de particiones debe ser al menos 1")
        Integer partitions
) {}
