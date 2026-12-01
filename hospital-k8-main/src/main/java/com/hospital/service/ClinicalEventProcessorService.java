package com.hospital.service;

import com.hospital.dto.PatientEventDTO;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.Collections;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedDeque;

/**
 * Lógica de negocio clínica desacoplada de la infraestructura de mensajería Kafka.
 */
@Service
public class ClinicalEventProcessorService {

    private static final Logger log = LoggerFactory.getLogger(ClinicalEventProcessorService.class);
    private static final int MAX_RECENT_EVENTS = 50;

    private final Deque<PatientEventDTO> recentClinicalEvents = new ConcurrentLinkedDeque<>();

    public void processPatientEvent(PatientEventDTO event) {
        if (event == null) {
            throw new IllegalArgumentException("El evento de paciente no puede ser nulo");
        }

        // Simulación controlada para demostrar resiliencia (3 reintentos x 2s -> DLT)
        boolean simulateError = (event.email() != null && event.email().toUpperCase().contains("FALLA_KAFKA"))
                || (event.firstName() != null && event.firstName().toUpperCase().contains("FALLA_KAFKA"));
        if (simulateError) {
            throw new IllegalStateException(
                    "Error clínico simulado para probar DefaultErrorHandler + DLT en paciente " + event.email());
        }

        log.info("[LÓGICA CLÍNICA] Procesando evento {} | Paciente ID={} | RUT={} | Nombre={} {} | Email={}",
                event.eventType(), event.patientId(), event.rut(), event.firstName(), event.lastName(), event.email());

        recentClinicalEvents.addFirst(event);
        while (recentClinicalEvents.size() > MAX_RECENT_EVENTS) {
            recentClinicalEvents.pollLast();
        }
    }

    public List<PatientEventDTO> getRecentClinicalEvents() {
        return Collections.unmodifiableList(recentClinicalEvents.stream().toList());
    }
}
