package com.hospital.dto;

import jakarta.validation.constraints.NotBlank;

public record RabbitBindingRequestDTO(
        @NotBlank(message = "El nombre de la cola es obligatorio")
        String queueName,

        @NotBlank(message = "El nombre del exchange es obligatorio")
        String exchangeName,

        String routingKey
) {}
