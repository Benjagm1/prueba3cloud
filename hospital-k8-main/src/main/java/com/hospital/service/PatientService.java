package com.hospital.service;

import com.hospital.dto.AuditEventDTO;
import com.hospital.dto.PatientEventDTO;
import com.hospital.model.Patient;
import com.hospital.repository.PatientRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Service
public class PatientService {

    private static final Logger log = LoggerFactory.getLogger(PatientService.class);
    private static final String SOURCE_SERVICE = "hospital-patient-service";

    private final PatientRepository patientRepository;
    private final RabbitTemplate rabbitTemplate;
    private final KafkaProducerService kafkaProducerService;

    @Value("${rabbitmq.exchanges.hospital}")
    private String exchange;

    @Value("${rabbitmq.routing-keys.notifications}")
    private String routingKey;

    public PatientService(
            PatientRepository patientRepository,
            RabbitTemplate rabbitTemplate,
            KafkaProducerService kafkaProducerService) {
        this.patientRepository = patientRepository;
        this.rabbitTemplate = rabbitTemplate;
        this.kafkaProducerService = kafkaProducerService;
    }

    @Transactional(readOnly = true)
    public List<Patient> findAll() {
        return patientRepository.findAll();
    }

    @Transactional(readOnly = true)
    public Optional<Patient> findById(Long id) {
        return patientRepository.findById(id);
    }

    @Transactional
    public Patient save(Patient patient) {
        boolean isUpdate = patient.getId() != null;
        Patient savedPatient = patientRepository.save(patient);
        String action = isUpdate ? "UPDATED" : "CREATED";
        log.info("Paciente {} en PostgreSQL local con ID: {}", action, savedPatient.getId());

        publishToRabbitMQ(action, savedPatient);
        publishToKafka(action, savedPatient);

        return savedPatient;
    }

    @Transactional
    public Patient update(Long id, Patient patientData) {
        Patient existingPatient = patientRepository.findById(id)
                .orElseThrow(() -> new RuntimeException("Paciente no encontrado con ID: " + id));

        existingPatient.setRut(patientData.getRut());
        existingPatient.setFirstName(patientData.getFirstName());
        existingPatient.setLastName(patientData.getLastName());
        existingPatient.setBirthDate(patientData.getBirthDate());
        existingPatient.setEmail(patientData.getEmail());

        Patient updatedPatient = patientRepository.save(existingPatient);
        log.info("Paciente actualizado en PostgreSQL local con ID: {}", updatedPatient.getId());

        publishToRabbitMQ("UPDATED", updatedPatient);
        publishToKafka("UPDATED", updatedPatient);

        return updatedPatient;
    }

    @Transactional
    public void deleteById(Long id) {
        Patient existingPatient = patientRepository.findById(id)
                .orElseThrow(() -> new RuntimeException("Paciente no encontrado con ID: " + id));

        patientRepository.delete(existingPatient);
        log.info("Paciente eliminado de PostgreSQL local con ID: {}", id);

        publishToRabbitMQ("DELETED", existingPatient);
        publishToKafka("DELETED", existingPatient);
    }

    private void publishToRabbitMQ(String action, Patient patient) {
        try {
            String message = String.format(
                    "PATIENT_%s | ID=%d | RUT=%s | Nombre=%s %s | Email=%s",
                    action,
                    patient.getId(),
                    patient.getRut(),
                    patient.getFirstName(),
                    patient.getLastName(),
                    patient.getEmail()
            );
            rabbitTemplate.convertAndSend(exchange, routingKey, message);
            log.info("Notificación '{}' publicada en RabbitMQ exchange '{}' (routingKey='{}').", action, exchange, routingKey);
        } catch (Exception e) {
            log.error("Error al publicar en RabbitMQ: {}", e.getMessage());
        }
    }

    private void publishToKafka(String action, Patient patient) {
        Instant now = Instant.now();
        String performedBy = resolveAuthenticatedUser();

        PatientEventDTO patientEvent = new PatientEventDTO(
                UUID.randomUUID().toString(),
                action,
                now,
                patient.getId(),
                patient.getRut(),
                patient.getFirstName(),
                patient.getLastName(),
                patient.getEmail(),
                SOURCE_SERVICE
        );

        AuditEventDTO auditEvent = new AuditEventDTO(
                UUID.randomUUID().toString(),
                "PATIENT_" + action,
                "Patient",
                patient.getId() != null ? String.valueOf(patient.getId()) : patient.getRut(),
                performedBy,
                now,
                String.format("Operación %s sobre paciente %s %s (RUT %s)",
                        action, patient.getFirstName(), patient.getLastName(), patient.getRut()),
                "SUCCESS"
        );

        kafkaProducerService.publishPatientEvent(patientEvent);
        kafkaProducerService.publishAuditEvent(auditEvent);
    }

    private String resolveAuthenticatedUser() {
        Authentication authentication = SecurityContextHolder.getContext().getAuthentication();
        if (authentication != null && authentication.isAuthenticated() && authentication.getName() != null) {
            return authentication.getName();
        }
        return "system";
    }
}
