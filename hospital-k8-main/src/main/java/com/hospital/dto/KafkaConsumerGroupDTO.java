package com.hospital.dto;

import java.util.List;

public record KafkaConsumerGroupDTO(
        String groupId,
        String state,
        String coordinator,
        int memberCount,
        List<MemberInfoDTO> members,
        List<GroupOffsetDTO> offsets
) {
    public record MemberInfoDTO(
            String memberId,
            String clientId,
            String host,
            List<String> assignedPartitions
    ) {}

    public record GroupOffsetDTO(
            String topic,
            int partition,
            long currentOffset,
            long logEndOffset,
            long lag
    ) {}
}
