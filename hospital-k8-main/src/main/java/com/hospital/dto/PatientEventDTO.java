package com.hospital.dto;

import java.time.Instant;

/**
 * Evento clínico tipado publicado al tópico Kafka hospital.patients.events.
 */
public record PatientEventDTO(
        String eventId,
        String eventType,
        Instant timestamp,
        Long patientId,
        String rut,
        String firstName,
        String lastName,
        String email,
        String sourceService
) {}
