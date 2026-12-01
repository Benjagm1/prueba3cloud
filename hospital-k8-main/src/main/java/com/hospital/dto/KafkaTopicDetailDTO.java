package com.hospital.dto;

import java.util.List;
import java.util.Map;

public record KafkaTopicDetailDTO(
        String name,
        int partitionsCount,
        int replicationFactor,
        boolean internal,
        Map<String, String> configs,
        List<PartitionInfoDTO> partitions
) {
    public record PartitionInfoDTO(
            int partition,
            int leader,
            List<Integer> replicas,
            List<Integer> isr
    ) {}
}
