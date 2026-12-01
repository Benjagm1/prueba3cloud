package com.hospital.config;

import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.*;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.util.backoff.FixedBackOff;

import java.util.HashMap;
import java.util.Map;

@Configuration
@EnableKafka
public class KafkaConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaConfig.class);

    @Value("${spring.kafka.bootstrap-servers:localhost:9092,localhost:9093,localhost:9094}")
    private String bootstrapServers;

    @Value("${kafka.topics.replication-factor:3}")
    private int topicReplicationFactor;

    @Value("${kafka.topics.patient-events:hospital.patients.events}")
    private String patientEventsTopic;

    @Value("${kafka.topics.patient-events-dlt:hospital.patients.events.DLT}")
    private String patientEventsDltTopic;

    @Value("${kafka.topics.audit-logs:hospital.audit.logs}")
    private String auditLogsTopic;

    @Value("${kafka.topics.patient-events-retention-ms:604800000}")
    private String patientEventsRetentionMs;

    @Value("${kafka.topics.audit-logs-retention-ms:2592000000}")
    private String auditLogsRetentionMs;

    @Bean
    public KafkaAdmin kafkaAdmin() {
        Map<String, Object> configs = new HashMap<>();
        configs.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        KafkaAdmin admin = new KafkaAdmin(configs);
        admin.setFatalIfBrokerNotAvailable(false);
        return admin;
    }

    /**
     * Tópico 1: Eventos clínicos de pacientes (3 particiones, réplica 3 en clúster local, cleanup.policy=delete, retención explícita).
     */
    @Bean
    public NewTopic patientEventsTopic() {
        return TopicBuilder.name(patientEventsTopic)
                .partitions(3)
                .replicas(topicReplicationFactor)
                .config(TopicConfig.RETENTION_MS_CONFIG, patientEventsRetentionMs)
                .config(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_DELETE)
                .build();
    }

    /**
     * Dead Letter Topic (DLT) para mensajes fallidos de eventos de pacientes tras agotar reintentos.
     */
    @Bean
    public NewTopic patientEventsDltTopic() {
        return TopicBuilder.name(patientEventsDltTopic)
                .partitions(3)
                .replicas(topicReplicationFactor)
                .config(TopicConfig.RETENTION_MS_CONFIG, patientEventsRetentionMs)
                .config(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_DELETE)
                .build();
    }

    /**
     * Tópico 2: Logs de auditoría del sistema hospitalario (2 particiones, réplica 3 en clúster local, retención explícita).
     */
    @Bean
    public NewTopic auditLogsTopic() {
        return TopicBuilder.name(auditLogsTopic)
                .partitions(2)
                .replicas(topicReplicationFactor)
                .config(TopicConfig.RETENTION_MS_CONFIG, auditLogsRetentionMs)
                .config(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_DELETE)
                .build();
    }

    @Bean
    public ProducerFactory<String, Object> producerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.RETRIES_CONFIG, 3);
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        config.put(JsonSerializer.ADD_TYPE_INFO_HEADERS, true);
        return new DefaultKafkaProducerFactory<>(config);
    }

    @Bean
    public KafkaTemplate<String, Object> kafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }

    @Bean
    public ConsumerFactory<String, Object> consumerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);
        config.put(ErrorHandlingDeserializer.KEY_DESERIALIZER_CLASS, StringDeserializer.class);
        config.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, JsonDeserializer.class);
        config.put(JsonDeserializer.TRUSTED_PACKAGES, "*");
        return new DefaultKafkaConsumerFactory<>(config);
    }

    /**
     * Resiliencia Kafka: 3 reintentos cada 2 segundos (FixedBackOff) y envío automático a DLT.
     */
    @Bean
    public DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<String, Object> kafkaTemplate) {
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
                kafkaTemplate,
                (record, ex) -> {
                    String targetTopic = patientEventsTopic.equals(record.topic())
                            ? patientEventsDltTopic
                            : record.topic() + ".DLT";
                    log.error("Mensaje fallido tras reintentos en tópico '{}' [partición {}, offset {}]. Redirigiendo a DLT '{}'. Causa: {}",
                            record.topic(), record.partition(), record.offset(), targetTopic, ex.getMessage());
                    return new TopicPartition(targetTopic, record.partition());
                }
        );

        FixedBackOff backOff = new FixedBackOff(2000L, 3L);
        DefaultErrorHandler errorHandler = new DefaultErrorHandler(recoverer, backOff);
        errorHandler.setRetryListeners((record, ex, deliveryAttempt) ->
                log.warn("Reintento {}/3 procesando mensaje Kafka de tópico '{}' [offset {}]: {}",
                        deliveryAttempt, record.topic(), record.offset(), ex.getMessage())
        );
        return errorHandler;
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object> kafkaListenerContainerFactory(
            ConsumerFactory<String, Object> consumerFactory,
            DefaultErrorHandler kafkaErrorHandler) {
        ConcurrentKafkaListenerContainerFactory<String, Object> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.setCommonErrorHandler(kafkaErrorHandler);
        return factory;
    }
}
