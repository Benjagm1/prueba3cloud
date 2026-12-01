package com.hospital.controller;

import com.hospital.dto.ApiResponseDTO;
import com.hospital.dto.QueueRequestDTO;
import com.hospital.dto.RabbitBindingRequestDTO;
import com.hospital.dto.RabbitExchangeInfoDTO;
import com.hospital.dto.RabbitExchangeRequestDTO;
import com.hospital.dto.RabbitQueueInfoDTO;
import com.hospital.service.RabbitAdminService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping("/api/admin/rabbit")
@Tag(name = "RabbitMQ Admin", description = "Administración programática de colas, DLQ, exchanges y bindings en RabbitMQ mediante AmqpAdmin")
public class RabbitAdminController {

    private final RabbitAdminService adminService;

    public RabbitAdminController(RabbitAdminService adminService) {
        this.adminService = adminService;
    }

    @GetMapping("/queues")
    @Operation(summary = "Listar colas RabbitMQ", description = "Lista las colas del broker local con conteo de mensajes, consumidores y configuración DLQ")
    public ResponseEntity<ApiResponseDTO<List<RabbitQueueInfoDTO>>> listQueues() {
        try {
            List<RabbitQueueInfoDTO> queues = adminService.listQueues();
            return ResponseEntity.ok(new ApiResponseDTO<>(true, HttpStatus.OK.value(),
                    "Colas RabbitMQ obtenidas exitosamente.", queues, (long) queues.size()));
        } catch (Exception ex) {
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .body(new ApiResponseDTO<>(false, HttpStatus.SERVICE_UNAVAILABLE.value(),
                            "Error al listar colas RabbitMQ: " + ex.getMessage(), null, 0L));
        }
    }

    @PostMapping("/queues")
    @Operation(summary = "Crear cola RabbitMQ (y DLQ vinculada)", description = "Crea una cola durable y su DLQ vinculada mediante AmqpAdmin")
    public ResponseEntity<ApiResponseDTO<RabbitQueueInfoDTO>> createQueue(@Valid @RequestBody QueueRequestDTO request) {
        try {
            RabbitQueueInfoDTO created = adminService.createQueue(request);
            return ResponseEntity.status(HttpStatus.CREATED)
                    .body(new ApiResponseDTO<>(true, HttpStatus.CREATED.value(),
                            "Cola '" + created.name() + "' creada exitosamente.", created, 1L));
        } catch (Exception ex) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                    .body(new ApiResponseDTO<>(false, HttpStatus.BAD_REQUEST.value(),
                            "Error al crear cola RabbitMQ: " + ex.getMessage(), null, 0L));
        }
    }

    @DeleteMapping("/queues/{name}")
    @Operation(summary = "Eliminar cola RabbitMQ", description = "Elimina una cola RabbitMQ y opcionalmente su DLQ asociada (?deleteDlq=true)")
    public ResponseEntity<ApiResponseDTO<Void>> deleteQueue(
            @PathVariable String name,
            @RequestParam(defaultValue = "false") boolean deleteDlq) {
        try {
            adminService.deleteQueue(name, deleteDlq);
            return ResponseEntity.ok(new ApiResponseDTO<>(true, HttpStatus.OK.value(),
                    "Cola '" + name + "' eliminada exitosamente.", null, 0L));
        } catch (Exception ex) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                    .body(new ApiResponseDTO<>(false, HttpStatus.BAD_REQUEST.value(),
                            "Error al eliminar cola '" + name + "': " + ex.getMessage(), null, 0L));
        }
    }

    @GetMapping("/exchanges")
    @Operation(summary = "Listar exchanges RabbitMQ", description = "Lista los exchanges personalizados configurados en RabbitMQ")
    public ResponseEntity<ApiResponseDTO<List<RabbitExchangeInfoDTO>>> listExchanges() {
        try {
            List<RabbitExchangeInfoDTO> exchanges = adminService.listExchanges();
            return ResponseEntity.ok(new ApiResponseDTO<>(true, HttpStatus.OK.value(),
                    "Exchanges RabbitMQ obtenidos exitosamente.", exchanges, (long) exchanges.size()));
        } catch (Exception ex) {
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .body(new ApiResponseDTO<>(false, HttpStatus.SERVICE_UNAVAILABLE.value(),
                            "Error al listar exchanges RabbitMQ: " + ex.getMessage(), null, 0L));
        }
    }

    @PostMapping("/exchanges")
    @Operation(summary = "Crear exchange RabbitMQ", description = "Declara un exchange (direct, topic, fanout, headers) usando AmqpAdmin")
    public ResponseEntity<ApiResponseDTO<RabbitExchangeInfoDTO>> createExchange(@Valid @RequestBody RabbitExchangeRequestDTO request) {
        try {
            RabbitExchangeInfoDTO created = adminService.createExchange(request);
            return ResponseEntity.status(HttpStatus.CREATED)
                    .body(new ApiResponseDTO<>(true, HttpStatus.CREATED.value(),
                            "Exchange '" + created.name() + "' creado exitosamente.", created, 1L));
        } catch (Exception ex) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                    .body(new ApiResponseDTO<>(false, HttpStatus.BAD_REQUEST.value(),
                            "Error al crear exchange: " + ex.getMessage(), null, 0L));
        }
    }

    @DeleteMapping("/exchanges/{name}")
    @Operation(summary = "Eliminar exchange RabbitMQ", description = "Elimina un exchange existente mediante AmqpAdmin")
    public ResponseEntity<ApiResponseDTO<Void>> deleteExchange(@PathVariable String name) {
        try {
            adminService.deleteExchange(name);
            return ResponseEntity.ok(new ApiResponseDTO<>(true, HttpStatus.OK.value(),
                    "Exchange '" + name + "' eliminado exitosamente.", null, 0L));
        } catch (Exception ex) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                    .body(new ApiResponseDTO<>(false, HttpStatus.BAD_REQUEST.value(),
                            "Error al eliminar exchange: " + ex.getMessage(), null, 0L));
        }
    }

    @PostMapping("/bindings")
    @Operation(summary = "Crear binding RabbitMQ", description = "Enlaza una cola con un exchange mediante una routing key")
    public ResponseEntity<ApiResponseDTO<Void>> createBinding(@Valid @RequestBody RabbitBindingRequestDTO request) {
        try {
            adminService.createBinding(request);
            return ResponseEntity.status(HttpStatus.CREATED)
                    .body(new ApiResponseDTO<>(true, HttpStatus.CREATED.value(),
                            "Binding creado entre cola '" + request.queueName() + "' y exchange '" + request.exchangeName() + "'.",
                            null, 0L));
        } catch (Exception ex) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                    .body(new ApiResponseDTO<>(false, HttpStatus.BAD_REQUEST.value(),
                            "Error al crear binding: " + ex.getMessage(), null, 0L));
        }
    }

    @DeleteMapping("/bindings")
    @Operation(summary = "Eliminar binding RabbitMQ", description = "Remueve el enlace entre una cola y un exchange")
    public ResponseEntity<ApiResponseDTO<Void>> removeBinding(@Valid @RequestBody RabbitBindingRequestDTO request) {
        try {
            adminService.removeBinding(request);
            return ResponseEntity.ok(new ApiResponseDTO<>(true, HttpStatus.OK.value(),
                    "Binding eliminado entre cola '" + request.queueName() + "' y exchange '" + request.exchangeName() + "'.",
                    null, 0L));
        } catch (Exception ex) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                    .body(new ApiResponseDTO<>(false, HttpStatus.BAD_REQUEST.value(),
                            "Error al eliminar binding: " + ex.getMessage(), null, 0L));
        }
    }
}
