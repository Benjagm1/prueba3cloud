package com.hospital.dto;

import jakarta.validation.constraints.NotBlank;

public record RabbitExchangeRequestDTO(
        @NotBlank(message = "El nombre del exchange es obligatorio")
        String name,

        @NotBlank(message = "El tipo de exchange es obligatorio (direct, topic, fanout, headers)")
        String type,

        Boolean durable
) {}
