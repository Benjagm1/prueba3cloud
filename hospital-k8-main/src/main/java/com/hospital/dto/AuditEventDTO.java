package com.hospital.dto;

import java.time.Instant;

/**
 * Evento de auditoría tipado publicado al tópico Kafka hospital.audit.logs.
 */
public record AuditEventDTO(
        String auditId,
        String action,
        String entityType,
        String entityId,
        String performedBy,
        Instant timestamp,
        String details,
        String status
) {}
