package com.hospital.service;

import com.hospital.dto.AuditEventDTO;
import com.hospital.dto.PatientEventDTO;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

/**
 * Consumidores Kafka separados por tópico y Consumer Group, delegando la lógica de negocio a servicios dedicados.
 */
@Service
public class KafkaConsumerService {

    private static final Logger log = LoggerFactory.getLogger(KafkaConsumerService.class);

    private final ClinicalEventProcessorService clinicalProcessor;
    private final AuditEventProcessorService auditProcessor;

    public KafkaConsumerService(
            ClinicalEventProcessorService clinicalProcessor,
            AuditEventProcessorService auditProcessor) {
        this.clinicalProcessor = clinicalProcessor;
        this.auditProcessor = auditProcessor;
    }

    @KafkaListener(
            topics = "${kafka.topics.patient-events:hospital.patients.events}",
            groupId = "${kafka.groups.clinical:hospital-clinical-group}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumePatientEvent(PatientEventDTO event) {
        log.debug("KafkaListener [hospital-clinical-group] recibió evento {}", event.eventId());
        clinicalProcessor.processPatientEvent(event);
    }

    @KafkaListener(
            topics = "${kafka.topics.audit-logs:hospital.audit.logs}",
            groupId = "${kafka.groups.audit:hospital-audit-group}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumeAuditEvent(AuditEventDTO event) {
        log.debug("KafkaListener [hospital-audit-group] recibió auditoría {}", event.auditId());
        auditProcessor.processAuditEvent(event);
    }

    @KafkaListener(
            topics = "${kafka.topics.patient-events-dlt:hospital.patients.events.DLT}",
            groupId = "${kafka.groups.clinical:hospital-clinical-group}-dlt",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumePatientEventDlt(ConsumerRecord<String, Object> record) {
        log.warn("[KAFKA DLT] Mensaje capturado en '{}' [partición={}, offset={}, key={}]: {}",
                record.topic(), record.partition(), record.offset(), record.key(), record.value());
    }
}
