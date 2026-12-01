package com.hospital.service;

import com.hospital.dto.KafkaConsumerGroupDTO;
import com.hospital.dto.KafkaTopicConfigUpdateDTO;
import com.hospital.dto.KafkaTopicDetailDTO;
import com.hospital.dto.KafkaTopicRequestDTO;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.stereotype.Service;

import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * Servicio de administración programática de Apache Kafka mediante AdminClient / KafkaAdmin.
 */
@Service
public class KafkaAdminService {

    private static final long ADMIN_TIMEOUT_SECONDS = 10L;
    private static final Set<String> TRACKED_CONFIG_KEYS = Set.of(
            TopicConfig.RETENTION_MS_CONFIG,
            TopicConfig.CLEANUP_POLICY_CONFIG,
            TopicConfig.RETENTION_BYTES_CONFIG,
            TopicConfig.SEGMENT_MS_CONFIG,
            TopicConfig.MAX_MESSAGE_BYTES_CONFIG
    );

    private final KafkaAdmin kafkaAdmin;

    public KafkaAdminService(KafkaAdmin kafkaAdmin) {
        this.kafkaAdmin = kafkaAdmin;
    }

    private AdminClient createAdminClient() {
        return AdminClient.create(kafkaAdmin.getConfigurationProperties());
    }

    public KafkaTopicDetailDTO createTopic(KafkaTopicRequestDTO request) throws Exception {
        int partitions = request.partitions() != null ? request.partitions() : 1;
        short replicationFactor = request.replicationFactor() != null ? request.replicationFactor() : 1;

        NewTopic newTopic = new NewTopic(request.name().trim(), partitions, replicationFactor);
        Map<String, String> configs = new HashMap<>();
        if (request.retentionMs() != null && request.retentionMs() > 0) {
            configs.put(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(request.retentionMs()));
        }
        String cleanupPolicy = (request.cleanupPolicy() != null && !request.cleanupPolicy().isBlank())
                ? request.cleanupPolicy().trim()
                : TopicConfig.CLEANUP_POLICY_DELETE;
        configs.put(TopicConfig.CLEANUP_POLICY_CONFIG, cleanupPolicy);
        newTopic.configs(configs);

        try (AdminClient client = createAdminClient()) {
            client.createTopics(List.of(newTopic))
                    .all()
                    .get(ADMIN_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            return describeTopicWithClient(client, request.name().trim());
        }
    }

    public List<KafkaTopicDetailDTO> listTopics() throws Exception {
        try (AdminClient client = createAdminClient()) {
            Set<String> topicNames = client.listTopics(new ListTopicsOptions().listInternal(false))
                    .names()
                    .get(ADMIN_TIMEOUT_SECONDS, TimeUnit.SECONDS);

            if (topicNames.isEmpty()) {
                return Collections.emptyList();
            }

            List<String> sortedNames = new ArrayList<>(topicNames);
            Collections.sort(sortedNames);

            Map<String, TopicDescription> descriptions = client.describeTopics(sortedNames)
                    .allTopicNames()
                    .get(ADMIN_TIMEOUT_SECONDS, TimeUnit.SECONDS);

            List<ConfigResource> configResources = sortedNames.stream()
                    .map(name -> new ConfigResource(ConfigResource.Type.TOPIC, name))
                    .toList();

            Map<ConfigResource, Config> configsMap = client.describeConfigs(configResources)
                    .all()
                    .get(ADMIN_TIMEOUT_SECONDS, TimeUnit.SECONDS);

            List<KafkaTopicDetailDTO> result = new ArrayList<>();
            for (String name : sortedNames) {
                TopicDescription desc = descriptions.get(name);
                Config config = configsMap.get(new ConfigResource(ConfigResource.Type.TOPIC, name));
                if (desc != null) {
                    result.add(toTopicDetailDTO(desc, config));
                }
            }
            return result;
        }
    }

    public KafkaTopicDetailDTO describeTopic(String topicName) throws Exception {
        try (AdminClient client = createAdminClient()) {
            return describeTopicWithClient(client, topicName);
        }
    }

    public KafkaTopicDetailDTO updateTopicConfig(String topicName, KafkaTopicConfigUpdateDTO update) throws Exception {
        try (AdminClient client = createAdminClient()) {
            KafkaTopicDetailDTO current = describeTopicWithClient(client, topicName);

            // 1. Alterar configuraciones de retención / cleanup.policy
            List<AlterConfigOp> ops = new ArrayList<>();
            if (update.retentionMs() != null && update.retentionMs() > 0) {
                ops.add(new AlterConfigOp(
                        new ConfigEntry(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(update.retentionMs())),
                        AlterConfigOp.OpType.SET
                ));
            }
            if (update.cleanupPolicy() != null && !update.cleanupPolicy().isBlank()) {
                ops.add(new AlterConfigOp(
                        new ConfigEntry(TopicConfig.CLEANUP_POLICY_CONFIG, update.cleanupPolicy().trim()),
                        AlterConfigOp.OpType.SET
                ));
            }

            if (!ops.isEmpty()) {
                ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, topicName);
                client.incrementalAlterConfigs(Map.of(resource, ops))
                        .all()
                        .get(ADMIN_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            }

            // 2. Aumentar particiones si se solicitó un valor superior al actual
            if (update.partitions() != null && update.partitions() > current.partitionsCount()) {
                client.createPartitions(Map.of(topicName, NewPartitions.increaseTo(update.partitions())))
                        .all()
                        .get(ADMIN_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            } else if (update.partitions() != null && update.partitions() < current.partitionsCount()) {
                throw new IllegalArgumentException(
                        "Kafka no permite reducir el número de particiones (actual: " + current.partitionsCount() + ").");
            }

            return describeTopicWithClient(client, topicName);
        }
    }

    public void deleteTopic(String topicName) throws Exception {
        try (AdminClient client = createAdminClient()) {
            client.deleteTopics(List.of(topicName))
                    .all()
                    .get(ADMIN_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }
    }

    public List<KafkaConsumerGroupDTO> listConsumerGroups() throws Exception {
        try (AdminClient client = createAdminClient()) {
            Collection<ConsumerGroupListing> listings = client.listConsumerGroups()
                    .all()
                    .get(ADMIN_TIMEOUT_SECONDS, TimeUnit.SECONDS);

            if (listings.isEmpty()) {
                return Collections.emptyList();
            }

            List<String> groupIds = listings.stream()
                    .map(ConsumerGroupListing::groupId)
                    .sorted()
                    .toList();

            Map<String, ConsumerGroupDescription> descriptions = client.describeConsumerGroups(groupIds)
                    .all()
                    .get(ADMIN_TIMEOUT_SECONDS, TimeUnit.SECONDS);

            List<KafkaConsumerGroupDTO> result = new ArrayList<>();
            for (String groupId : groupIds) {
                ConsumerGroupDescription desc = descriptions.get(groupId);
                if (desc != null) {
                    result.add(buildConsumerGroupDTO(client, desc));
                }
            }
            return result;
        }
    }

    public KafkaConsumerGroupDTO describeConsumerGroup(String groupId) throws Exception {
        try (AdminClient client = createAdminClient()) {
            Map<String, ConsumerGroupDescription> descriptions = client.describeConsumerGroups(List.of(groupId))
                    .all()
                    .get(ADMIN_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            ConsumerGroupDescription desc = descriptions.get(groupId);
            if (desc == null) {
                throw new IllegalArgumentException("Consumer Group no encontrado: " + groupId);
            }
            return buildConsumerGroupDTO(client, desc);
        }
    }

    private KafkaTopicDetailDTO describeTopicWithClient(AdminClient client, String topicName) throws Exception {
        Map<String, TopicDescription> descriptions = client.describeTopics(List.of(topicName))
                .allTopicNames()
                .get(ADMIN_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        TopicDescription desc = descriptions.get(topicName);
        if (desc == null) {
            throw new IllegalArgumentException("Tópico Kafka no encontrado: " + topicName);
        }
        ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, topicName);
        Config config = client.describeConfigs(List.of(resource))
                .all()
                .get(ADMIN_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .get(resource);
        return toTopicDetailDTO(desc, config);
    }

    private KafkaTopicDetailDTO toTopicDetailDTO(TopicDescription desc, Config config) {
        List<KafkaTopicDetailDTO.PartitionInfoDTO> partitionInfos = desc.partitions().stream()
                .map(p -> new KafkaTopicDetailDTO.PartitionInfoDTO(
                        p.partition(),
                        p.leader() != null ? p.leader().id() : -1,
                        p.replicas().stream().map(Node::id).toList(),
                        p.isr().stream().map(Node::id).toList()
                ))
                .toList();

        int replicationFactor = desc.partitions().isEmpty()
                ? 0
                : desc.partitions().get(0).replicas().size();

        Map<String, String> configEntries = new LinkedHashMap<>();
        if (config != null) {
            config.entries().stream()
                    .filter(e -> TRACKED_CONFIG_KEYS.contains(e.name()) || !e.isDefault())
                    .sorted(Comparator.comparing(ConfigEntry::name))
                    .forEach(e -> configEntries.put(e.name(), e.value()));
        }

        return new KafkaTopicDetailDTO(
                desc.name(),
                desc.partitions().size(),
                replicationFactor,
                desc.isInternal(),
                configEntries,
                partitionInfos
        );
    }

    private KafkaConsumerGroupDTO buildConsumerGroupDTO(AdminClient client, ConsumerGroupDescription desc) throws Exception {
        List<KafkaConsumerGroupDTO.MemberInfoDTO> members = desc.members().stream()
                .map(m -> new KafkaConsumerGroupDTO.MemberInfoDTO(
                        m.consumerId(),
                        m.clientId(),
                        m.host(),
                        m.assignment().topicPartitions().stream()
                                .map(tp -> tp.topic() + "[" + tp.partition() + "]")
                                .sorted()
                                .toList()
                ))
                .toList();

        Map<TopicPartition, OffsetAndMetadata> committedOffsets = client
                .listConsumerGroupOffsets(desc.groupId())
                .partitionsToOffsetAndMetadata()
                .get(ADMIN_TIMEOUT_SECONDS, TimeUnit.SECONDS);

        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> endOffsets = Collections.emptyMap();
        if (!committedOffsets.isEmpty()) {
            Map<TopicPartition, OffsetSpec> offsetSpecs = committedOffsets.keySet().stream()
                    .collect(Collectors.toMap(tp -> tp, tp -> OffsetSpec.latest()));
            endOffsets = client.listOffsets(offsetSpecs)
                    .all()
                    .get(ADMIN_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }

        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> finalEndOffsets = endOffsets;
        List<KafkaConsumerGroupDTO.GroupOffsetDTO> offsetList = committedOffsets.entrySet().stream()
                .sorted(Comparator.comparing((Map.Entry<TopicPartition, OffsetAndMetadata> e) -> e.getKey().topic())
                        .thenComparingInt(e -> e.getKey().partition()))
                .map(entry -> {
                    TopicPartition tp = entry.getKey();
                    long currentOffset = entry.getValue() != null ? entry.getValue().offset() : 0L;
                    ListOffsetsResult.ListOffsetsResultInfo endInfo = finalEndOffsets.get(tp);
                    long logEndOffset = endInfo != null ? endInfo.offset() : currentOffset;
                    long lag = Math.max(0L, logEndOffset - currentOffset);
                    return new KafkaConsumerGroupDTO.GroupOffsetDTO(
                            tp.topic(),
                            tp.partition(),
                            currentOffset,
                            logEndOffset,
                            lag
                    );
                })
                .toList();

        String coordinator = desc.coordinator() != null
                ? desc.coordinator().host() + ":" + desc.coordinator().port()
                : "N/A";

        return new KafkaConsumerGroupDTO(
                desc.groupId(),
                desc.state() != null ? desc.state().toString() : "UNKNOWN",
                coordinator,
                members.size(),
                members,
                offsetList
        );
    }
}
