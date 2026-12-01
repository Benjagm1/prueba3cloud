package com.hospital.controller;

import com.hospital.dto.ApiResponseDTO;
import com.hospital.dto.KafkaConsumerGroupDTO;
import com.hospital.dto.KafkaTopicConfigUpdateDTO;
import com.hospital.dto.KafkaTopicDetailDTO;
import com.hospital.dto.KafkaTopicRequestDTO;
import com.hospital.service.KafkaAdminService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping("/api/admin/kafka")
@Tag(name = "Kafka Admin", description = "Administración programática de tópicos, configuraciones y Consumer Groups de Apache Kafka")
public class KafkaAdminController {

    private final KafkaAdminService kafkaAdminService;

    public KafkaAdminController(KafkaAdminService kafkaAdminService) {
        this.kafkaAdminService = kafkaAdminService;
    }

    @PostMapping("/topics")
    @Operation(summary = "Crear tópico Kafka", description = "Crea un tópico Kafka especificando particiones, factor de replicación y retention.ms")
    public ResponseEntity<ApiResponseDTO<KafkaTopicDetailDTO>> createTopic(@Valid @RequestBody KafkaTopicRequestDTO request) {
        try {
            KafkaTopicDetailDTO created = kafkaAdminService.createTopic(request);
            return ResponseEntity.status(HttpStatus.CREATED)
                    .body(new ApiResponseDTO<>(true, HttpStatus.CREATED.value(),
                            "Tópico Kafka '" + created.name() + "' creado exitosamente.", created, 1L));
        } catch (Exception ex) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                    .body(new ApiResponseDTO<>(false, HttpStatus.BAD_REQUEST.value(),
                            "Error al crear tópico Kafka: " + resolveRootMessage(ex), null, 0L));
        }
    }

    @GetMapping("/topics")
    @Operation(summary = "Listar tópicos Kafka", description = "Lista todos los tópicos del clúster local con particiones y configuraciones")
    public ResponseEntity<ApiResponseDTO<List<KafkaTopicDetailDTO>>> listTopics() {
        try {
            List<KafkaTopicDetailDTO> topics = kafkaAdminService.listTopics();
            return ResponseEntity.ok(new ApiResponseDTO<>(true, HttpStatus.OK.value(),
                    "Tópicos Kafka obtenidos exitosamente.", topics, (long) topics.size()));
        } catch (Exception ex) {
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .body(new ApiResponseDTO<>(false, HttpStatus.SERVICE_UNAVAILABLE.value(),
                            "Error al consultar tópicos en Kafka: " + resolveRootMessage(ex), null, 0L));
        }
    }

    @GetMapping("/topics/{name}")
    @Operation(summary = "Describir tópico Kafka", description = "Obtiene el detalle de particiones, líderes, réplicas y configuraciones de un tópico")
    public ResponseEntity<ApiResponseDTO<KafkaTopicDetailDTO>> describeTopic(@PathVariable String name) {
        try {
            KafkaTopicDetailDTO detail = kafkaAdminService.describeTopic(name);
            return ResponseEntity.ok(new ApiResponseDTO<>(true, HttpStatus.OK.value(),
                    "Detalle del tópico obtenido exitosamente.", detail, 1L));
        } catch (Exception ex) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND)
                    .body(new ApiResponseDTO<>(false, HttpStatus.NOT_FOUND.value(),
                            "Error al describir tópico '" + name + "': " + resolveRootMessage(ex), null, 0L));
        }
    }

    @PutMapping("/topics/{name}/config")
    @Operation(summary = "Modificar configuración de tópico Kafka", description = "Actualiza retention.ms, cleanup.policy y/o aumenta el número de particiones")
    public ResponseEntity<ApiResponseDTO<KafkaTopicDetailDTO>> updateTopicConfig(
            @PathVariable String name,
            @Valid @RequestBody KafkaTopicConfigUpdateDTO update) {
        try {
            KafkaTopicDetailDTO updated = kafkaAdminService.updateTopicConfig(name, update);
            return ResponseEntity.ok(new ApiResponseDTO<>(true, HttpStatus.OK.value(),
                    "Configuración del tópico '" + name + "' actualizada exitosamente.", updated, 1L));
        } catch (Exception ex) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                    .body(new ApiResponseDTO<>(false, HttpStatus.BAD_REQUEST.value(),
                            "Error al actualizar tópico '" + name + "': " + resolveRootMessage(ex), null, 0L));
        }
    }

    @DeleteMapping("/topics/{name}")
    @Operation(summary = "Eliminar tópico Kafka", description = "Elimina un tópico existente del clúster Kafka local")
    public ResponseEntity<ApiResponseDTO<Void>> deleteTopic(@PathVariable String name) {
        try {
            kafkaAdminService.deleteTopic(name);
            return ResponseEntity.ok(new ApiResponseDTO<>(true, HttpStatus.OK.value(),
                    "Tópico Kafka '" + name + "' eliminado exitosamente.", null, 0L));
        } catch (Exception ex) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                    .body(new ApiResponseDTO<>(false, HttpStatus.BAD_REQUEST.value(),
                            "Error al eliminar tópico '" + name + "': " + resolveRootMessage(ex), null, 0L));
        }
    }

    @GetMapping("/consumer-groups")
    @Operation(summary = "Listar Consumer Groups", description = "Lista todos los Consumer Groups activos con estado, miembros, offsets y lag")
    public ResponseEntity<ApiResponseDTO<List<KafkaConsumerGroupDTO>>> listConsumerGroups() {
        try {
            List<KafkaConsumerGroupDTO> groups = kafkaAdminService.listConsumerGroups();
            return ResponseEntity.ok(new ApiResponseDTO<>(true, HttpStatus.OK.value(),
                    "Consumer Groups obtenidos exitosamente.", groups, (long) groups.size()));
        } catch (Exception ex) {
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .body(new ApiResponseDTO<>(false, HttpStatus.SERVICE_UNAVAILABLE.value(),
                            "Error al consultar Consumer Groups: " + resolveRootMessage(ex), null, 0L));
        }
    }

    @GetMapping("/consumer-groups/{groupId}")
    @Operation(summary = "Inspeccionar Consumer Group", description = "Inspecciona miembros, particiones asignadas, offsets y lag de un Consumer Group")
    public ResponseEntity<ApiResponseDTO<KafkaConsumerGroupDTO>> describeConsumerGroup(@PathVariable String groupId) {
        try {
            KafkaConsumerGroupDTO group = kafkaAdminService.describeConsumerGroup(groupId);
            return ResponseEntity.ok(new ApiResponseDTO<>(true, HttpStatus.OK.value(),
                    "Detalle de Consumer Group obtenido exitosamente.", group, 1L));
        } catch (Exception ex) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND)
                    .body(new ApiResponseDTO<>(false, HttpStatus.NOT_FOUND.value(),
                            "Error al inspeccionar Consumer Group '" + groupId + "': " + resolveRootMessage(ex), null, 0L));
        }
    }

    private String resolveRootMessage(Throwable ex) {
        Throwable cause = ex;
        while (cause.getCause() != null) {
            cause = cause.getCause();
        }
        return cause.getMessage() != null ? cause.getMessage() : ex.toString();
    }
}
