package com.hospital.service;

import com.hospital.dto.AuditEventDTO;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.Collections;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedDeque;

/**
 * Lógica de negocio de auditoría desacoplada de la infraestructura de mensajería Kafka.
 */
@Service
public class AuditEventProcessorService {

    private static final Logger log = LoggerFactory.getLogger(AuditEventProcessorService.class);
    private static final int MAX_RECENT_AUDITS = 50;

    private final Deque<AuditEventDTO> recentAuditEvents = new ConcurrentLinkedDeque<>();

    public void processAuditEvent(AuditEventDTO event) {
        if (event == null) {
            throw new IllegalArgumentException("El evento de auditoría no puede ser nulo");
        }

        log.info("[LÓGICA AUDITORÍA] AuditID={} | Acción={} | Entidad={}({}) | Usuario={} | Estado={} | Detalle={}",
                event.auditId(), event.action(), event.entityType(), event.entityId(),
                event.performedBy(), event.status(), event.details());

        recentAuditEvents.addFirst(event);
        while (recentAuditEvents.size() > MAX_RECENT_AUDITS) {
            recentAuditEvents.pollLast();
        }
    }

    public List<AuditEventDTO> getRecentAuditEvents() {
        return Collections.unmodifiableList(recentAuditEvents.stream().toList());
    }
}
