package com.hospital.controller;

import com.hospital.dto.ApiResponseDTO;
import com.hospital.model.Patient;
import com.hospital.service.PatientService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping("/api/v1/patients")
@Tag(name = "Patients", description = "Operaciones CRUD de pacientes con publicación dual hacia Kafka y RabbitMQ")
public class PatientController {

    private final PatientService patientService;

    public PatientController(PatientService patientService) {
        this.patientService = patientService;
    }

    @GetMapping
    @Operation(summary = "Obtener lista de pacientes", description = "Obtiene todos los pacientes registrados en PostgreSQL local")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200", description = "Pacientes obtenidos satisfactoriamente"),
            @ApiResponse(responseCode = "204", description = "No se encontraron pacientes en el sistema")
    })
    public ResponseEntity<ApiResponseDTO<List<Patient>>> list() {
        List<Patient> patients = patientService.findAll();

        if (patients.isEmpty()) {
            ApiResponseDTO<List<Patient>> response = new ApiResponseDTO<>(
                    false,
                    HttpStatus.NO_CONTENT.value(),
                    "No se encontraron pacientes en el sistema",
                    null,
                    0L);
            return ResponseEntity.status(HttpStatus.NO_CONTENT).body(response);
        }

        ApiResponseDTO<List<Patient>> response = new ApiResponseDTO<>(
                true,
                HttpStatus.OK.value(),
                "Pacientes obtenidos satisfactoriamente",
                patients,
                (long) patients.size());

        return ResponseEntity.ok(response);
    }

    @PostMapping
    @Operation(summary = "Registrar paciente", description = "Persiste un paciente en PostgreSQL y emite eventos a Kafka y RabbitMQ")
    public ResponseEntity<ApiResponseDTO<Patient>> save(@Valid @RequestBody Patient patient) {
        try {
            Patient newPatient = patientService.save(patient);
            ApiResponseDTO<Patient> response = new ApiResponseDTO<>(
                    true,
                    HttpStatus.CREATED.value(),
                    "Paciente guardado satisfactoriamente",
                    newPatient,
                    1L);
            return ResponseEntity.status(HttpStatus.CREATED).body(response);
        } catch (Exception e) {
            ApiResponseDTO<Patient> response = new ApiResponseDTO<>(
                    false,
                    HttpStatus.INTERNAL_SERVER_ERROR.value(),
                    "Error al guardar paciente: " + e.getMessage(),
                    null,
                    0L);
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(response);
        }
    }

    @PutMapping("/{id}")
    @Operation(summary = "Actualizar paciente", description = "Actualiza un paciente existente y publica eventos UPDATED en Kafka y RabbitMQ")
    public ResponseEntity<ApiResponseDTO<Patient>> update(@PathVariable Long id, @Valid @RequestBody Patient patientData) {
        try {
            Patient updPatient = patientService.update(id, patientData);
            ApiResponseDTO<Patient> response = new ApiResponseDTO<>(
                    true,
                    HttpStatus.OK.value(),
                    "Paciente actualizado satisfactoriamente",
                    updPatient,
                    1L);
            return ResponseEntity.ok(response);
        } catch (Exception ex) {
            ApiResponseDTO<Patient> response = new ApiResponseDTO<>(
                    false,
                    HttpStatus.NOT_FOUND.value(),
                    ex.getMessage(),
                    null,
                    0L);
            return ResponseEntity.status(HttpStatus.NOT_FOUND).body(response);
        }
    }

    @DeleteMapping("/{id}")
    @Operation(summary = "Eliminar paciente", description = "Elimina un paciente y publica eventos DELETED en Kafka y RabbitMQ")
    public ResponseEntity<ApiResponseDTO<Void>> delete(@PathVariable Long id) {
        try {
            patientService.deleteById(id);
            ApiResponseDTO<Void> response = new ApiResponseDTO<>(
                    true,
                    HttpStatus.OK.value(),
                    "Paciente eliminado satisfactoriamente",
                    null,
                    0L);
            return ResponseEntity.ok(response);
        } catch (Exception ex) {
            ApiResponseDTO<Void> response = new ApiResponseDTO<>(
                    false,
                    HttpStatus.NOT_FOUND.value(),
                    ex.getMessage(),
                    null,
                    0L);
            return ResponseEntity.status(HttpStatus.NOT_FOUND).body(response);
        }
    }
}
