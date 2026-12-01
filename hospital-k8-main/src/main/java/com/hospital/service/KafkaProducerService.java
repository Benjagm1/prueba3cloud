package com.hospital.service;

import com.hospital.dto.AuditEventDTO;
import com.hospital.dto.PatientEventDTO;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

/**
 * Productor Kafka responsable de publicar eventos tipados hacia los tópicos clínicos y de auditoría.
 */
@Service
public class KafkaProducerService {

    private static final Logger log = LoggerFactory.getLogger(KafkaProducerService.class);

    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${kafka.topics.patient-events:hospital.patients.events}")
    private String patientEventsTopic;

    @Value("${kafka.topics.audit-logs:hospital.audit.logs}")
    private String auditLogsTopic;

    public KafkaProducerService(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void publishPatientEvent(PatientEventDTO event) {
        String key = event.patientId() != null ? String.valueOf(event.patientId()) : event.rut();
        try {
            kafkaTemplate.send(patientEventsTopic, key, event)
                    .whenComplete((result, ex) -> {
                        if (ex != null) {
                            log.error("Error publicando PatientEventDTO en '{}': {}", patientEventsTopic, ex.getMessage());
                        } else if (result != null) {
                            log.info("PatientEventDTO [{}] publicado en '{}' [partición={}, offset={}]",
                                    event.eventType(),
                                    patientEventsTopic,
                                    result.getRecordMetadata().partition(),
                                    result.getRecordMetadata().offset());
                        }
                    });
        } catch (Exception ex) {
            log.error("Excepción al enviar PatientEventDTO a Kafka: {}", ex.getMessage());
        }
    }

    public void publishAuditEvent(AuditEventDTO event) {
        String key = event.entityId() != null ? event.entityId() : event.auditId();
        try {
            kafkaTemplate.send(auditLogsTopic, key, event)
                    .whenComplete((result, ex) -> {
                        if (ex != null) {
                            log.error("Error publicando AuditEventDTO en '{}': {}", auditLogsTopic, ex.getMessage());
                        } else if (result != null) {
                            log.info("AuditEventDTO [{}] publicado en '{}' [partición={}, offset={}]",
                                    event.action(),
                                    auditLogsTopic,
                                    result.getRecordMetadata().partition(),
                                    result.getRecordMetadata().offset());
                        }
                    });
        } catch (Exception ex) {
            log.error("Excepción al enviar AuditEventDTO a Kafka: {}", ex.getMessage());
        }
    }
}
