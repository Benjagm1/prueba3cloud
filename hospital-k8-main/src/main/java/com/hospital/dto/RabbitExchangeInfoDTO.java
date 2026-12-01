package com.hospital.dto;

public record RabbitExchangeInfoDTO(
        String name,
        String type,
        boolean durable
) {}
