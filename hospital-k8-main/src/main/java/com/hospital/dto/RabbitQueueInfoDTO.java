package com.hospital.dto;

import java.util.Map;

public record RabbitQueueInfoDTO(
        String name,
        boolean durable,
        long messageCount,
        int consumerCount,
        String dlqName,
        String exchangeName,
        String routingKey,
        Map<String, Object> arguments
) {}
