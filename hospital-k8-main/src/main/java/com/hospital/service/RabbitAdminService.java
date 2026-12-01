package com.hospital.service;

import com.hospital.dto.QueueRequestDTO;
import com.hospital.dto.RabbitBindingRequestDTO;
import com.hospital.dto.RabbitExchangeInfoDTO;
import com.hospital.dto.RabbitExchangeRequestDTO;
import com.hospital.dto.RabbitQueueInfoDTO;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.*;
import org.springframework.amqp.core.Queue;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpHeaders;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClient;

import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Servicio de administración programática de RabbitMQ utilizando AmqpAdmin
 * (colas, DLQ vinculadas, exchanges y bindings) con consulta enriquecida al broker local.
 */
@Service
public class RabbitAdminService {

    private static final Logger log = LoggerFactory.getLogger(RabbitAdminService.class);

    private final AmqpAdmin amqpAdmin;
    private final RestClient managementRestClient;
    private final String defaultExchange;
    private final String defaultQueue;
    private final String defaultDlq;
    private final String defaultRoutingKey;

    private final Map<String, RabbitQueueInfoDTO> trackedQueues = new ConcurrentHashMap<>();
    private final Map<String, RabbitExchangeInfoDTO> trackedExchanges = new ConcurrentHashMap<>();

    public RabbitAdminService(
            AmqpAdmin amqpAdmin,
            @Value("${rabbitmq.exchanges.hospital:hospital.exchange}") String defaultExchange,
            @Value("${rabbitmq.queues.notifications:hospital.notifications.queue}") String defaultQueue,
            @Value("${rabbitmq.queues.notifications-dlq:hospital.notifications.dlq}") String defaultDlq,
            @Value("${rabbitmq.routing-keys.notifications:routing.notifications}") String defaultRoutingKey,
            @Value("${rabbitmq.management.url:http://localhost:15672}") String managementUrl,
            @Value("${spring.rabbitmq.username:admin}") String rabbitUser,
            @Value("${spring.rabbitmq.password:admin123}") String rabbitPass) {

        this.amqpAdmin = amqpAdmin;
        this.defaultExchange = defaultExchange;
        this.defaultQueue = defaultQueue;
        this.defaultDlq = defaultDlq;
        this.defaultRoutingKey = defaultRoutingKey;

        String basicAuth = Base64.getEncoder()
                .encodeToString((rabbitUser + ":" + rabbitPass).getBytes(StandardCharsets.UTF_8));
        this.managementRestClient = RestClient.builder()
                .baseUrl(managementUrl)
                .defaultHeader(HttpHeaders.AUTHORIZATION, "Basic " + basicAuth)
                .build();

        // Sembrar recursos configurados por defecto en RabbitMQConfig
        trackedExchanges.put(defaultExchange, new RabbitExchangeInfoDTO(defaultExchange, "direct", true));
        trackedQueues.put(defaultQueue, new RabbitQueueInfoDTO(
                defaultQueue, true, 0, 0, defaultDlq, defaultExchange, defaultRoutingKey,
                Map.of("x-dead-letter-exchange", defaultExchange, "x-dead-letter-routing-key", defaultRoutingKey + ".dlq")
        ));
        trackedQueues.put(defaultDlq, new RabbitQueueInfoDTO(
                defaultDlq, true, 0, 0, null, defaultExchange, defaultRoutingKey + ".dlq", Collections.emptyMap()
        ));
    }

    public RabbitQueueInfoDTO createQueue(QueueRequestDTO request) {
        String queueName = request.queueName().trim();
        boolean createDlq = request.createDlq() == null || request.createDlq();
        String exchangeName = (request.exchangeName() != null && !request.exchangeName().isBlank())
                ? request.exchangeName().trim()
                : defaultExchange;
        String routingKey = (request.routingKey() != null && !request.routingKey().isBlank())
                ? request.routingKey().trim()
                : queueName;

        DirectExchange exchange = new DirectExchange(exchangeName, true, false);
        amqpAdmin.declareExchange(exchange);
        trackedExchanges.putIfAbsent(exchangeName, new RabbitExchangeInfoDTO(exchangeName, "direct", true));

        String dlqName = null;
        Map<String, Object> args = new LinkedHashMap<>();

        if (createDlq) {
            dlqName = queueName + ".dlq";
            String dlqRoutingKey = routingKey + ".dlq";

            Queue dlq = QueueBuilder.durable(dlqName).build();
            amqpAdmin.declareQueue(dlq);
            amqpAdmin.declareBinding(BindingBuilder.bind(dlq).to(exchange).with(dlqRoutingKey));

            args.put("x-dead-letter-exchange", exchangeName);
            args.put("x-dead-letter-routing-key", dlqRoutingKey);

            trackedQueues.put(dlqName, new RabbitQueueInfoDTO(
                    dlqName, true, 0, 0, null, exchangeName, dlqRoutingKey, Collections.emptyMap()
            ));
        }

        QueueBuilder queueBuilder = QueueBuilder.durable(queueName);
        args.forEach(queueBuilder::withArgument);
        Queue mainQueue = queueBuilder.build();
        amqpAdmin.declareQueue(mainQueue);
        amqpAdmin.declareBinding(BindingBuilder.bind(mainQueue).to(exchange).with(routingKey));

        RabbitQueueInfoDTO info = buildQueueInfoFromAmqp(queueName, dlqName, exchangeName, routingKey, args);
        trackedQueues.put(queueName, info);
        return info;
    }

    public List<RabbitQueueInfoDTO> listQueues() {
        // Intentar lectura directa desde RabbitMQ Management API local (puerto 15672)
        try {
            List<Map<String, Object>> apiQueues = managementRestClient.get()
                    .uri("/api/queues")
                    .retrieve()
                    .body(new ParameterizedTypeReference<>() {});

            if (apiQueues != null) {
                List<RabbitQueueInfoDTO> result = new ArrayList<>();
                for (Map<String, Object> q : apiQueues) {
                    String name = String.valueOf(q.getOrDefault("name", ""));
                    boolean durable = Boolean.TRUE.equals(q.get("durable"));
                    long messages = ((Number) q.getOrDefault("messages", 0)).longValue();
                    int consumers = ((Number) q.getOrDefault("consumers", 0)).intValue();
                    @SuppressWarnings("unchecked")
                    Map<String, Object> arguments = q.get("arguments") instanceof Map<?, ?> m
                            ? (Map<String, Object>) m
                            : Collections.emptyMap();

                    RabbitQueueInfoDTO tracked = trackedQueues.get(name);
                    String dlqName = tracked != null ? tracked.dlqName() : resolveDlqFromArgs(arguments);
                    String exchangeName = tracked != null ? tracked.exchangeName()
                            : (arguments.get("x-dead-letter-exchange") != null ? String.valueOf(arguments.get("x-dead-letter-exchange")) : defaultExchange);
                    String routingKey = tracked != null ? tracked.routingKey() : name;

                    result.add(new RabbitQueueInfoDTO(name, durable, messages, consumers, dlqName, exchangeName, routingKey, arguments));
                }
                result.sort(Comparator.comparing(RabbitQueueInfoDTO::name));
                return result;
            }
        } catch (Exception ex) {
            log.debug("Fallback a AmqpAdmin.getQueueProperties() al listar colas RabbitMQ: {}", ex.getMessage());
        }

        // Fallback usando AmqpAdmin.getQueueProperties sobre las colas registradas
        List<RabbitQueueInfoDTO> fallback = new ArrayList<>();
        for (RabbitQueueInfoDTO tracked : trackedQueues.values()) {
            QueueInformation info = amqpAdmin.getQueueInfo(tracked.name());
            if (info != null) {
                fallback.add(new RabbitQueueInfoDTO(
                        tracked.name(),
                        tracked.durable(),
                        info.getMessageCount(),
                        info.getConsumerCount(),
                        tracked.dlqName(),
                        tracked.exchangeName(),
                        tracked.routingKey(),
                        tracked.arguments()
                ));
            }
        }
        fallback.sort(Comparator.comparing(RabbitQueueInfoDTO::name));
        return fallback;
    }

    public boolean deleteQueue(String queueName, boolean deleteDlq) {
        boolean deleted = amqpAdmin.deleteQueue(queueName);
        trackedQueues.remove(queueName);

        if (deleteDlq) {
            String dlqName = queueName + ".dlq";
            amqpAdmin.deleteQueue(dlqName);
            trackedQueues.remove(dlqName);
        }
        return deleted;
    }

    public RabbitExchangeInfoDTO createExchange(RabbitExchangeRequestDTO request) {
        String name = request.name().trim();
        String type = request.type().trim().toLowerCase();
        boolean durable = request.durable() == null || request.durable();

        Exchange exchange = switch (type) {
            case "direct" -> new DirectExchange(name, durable, false);
            case "topic" -> new TopicExchange(name, durable, false);
            case "fanout" -> new FanoutExchange(name, durable, false);
            case "headers" -> new HeadersExchange(name, durable, false);
            default -> throw new IllegalArgumentException(
                    "Tipo de exchange inválido '" + type + "'. Valores permitidos: direct, topic, fanout, headers.");
        };

        amqpAdmin.declareExchange(exchange);
        RabbitExchangeInfoDTO info = new RabbitExchangeInfoDTO(name, type, durable);
        trackedExchanges.put(name, info);
        return info;
    }

    public List<RabbitExchangeInfoDTO> listExchanges() {
        try {
            List<Map<String, Object>> apiExchanges = managementRestClient.get()
                    .uri("/api/exchanges")
                    .retrieve()
                    .body(new ParameterizedTypeReference<>() {});

            if (apiExchanges != null) {
                return apiExchanges.stream()
                        .map(e -> new RabbitExchangeInfoDTO(
                                String.valueOf(e.getOrDefault("name", "")),
                                String.valueOf(e.getOrDefault("type", "direct")),
                                Boolean.TRUE.equals(e.get("durable"))
                        ))
                        .filter(e -> !e.name().isBlank() && !e.name().startsWith("amq."))
                        .sorted(Comparator.comparing(RabbitExchangeInfoDTO::name))
                        .toList();
            }
        } catch (Exception ex) {
            log.debug("Fallback a exchanges registrados localmente: {}", ex.getMessage());
        }

        return trackedExchanges.values().stream()
                .sorted(Comparator.comparing(RabbitExchangeInfoDTO::name))
                .toList();
    }

    public boolean deleteExchange(String exchangeName) {
        boolean deleted = amqpAdmin.deleteExchange(exchangeName);
        trackedExchanges.remove(exchangeName);
        return deleted;
    }

    public void createBinding(RabbitBindingRequestDTO request) {
        String routingKey = request.routingKey() != null ? request.routingKey().trim() : "";
        Binding binding = new Binding(
                request.queueName().trim(),
                Binding.DestinationType.QUEUE,
                request.exchangeName().trim(),
                routingKey,
                Collections.emptyMap()
        );
        amqpAdmin.declareBinding(binding);
    }

    public void removeBinding(RabbitBindingRequestDTO request) {
        String routingKey = request.routingKey() != null ? request.routingKey().trim() : "";
        Binding binding = new Binding(
                request.queueName().trim(),
                Binding.DestinationType.QUEUE,
                request.exchangeName().trim(),
                routingKey,
                Collections.emptyMap()
        );
        amqpAdmin.removeBinding(binding);
    }

    private RabbitQueueInfoDTO buildQueueInfoFromAmqp(
            String queueName,
            String dlqName,
            String exchangeName,
            String routingKey,
            Map<String, Object> args) {
        long messages = 0;
        int consumers = 0;
        try {
            QueueInformation info = amqpAdmin.getQueueInfo(queueName);
            if (info != null) {
                messages = info.getMessageCount();
                consumers = info.getConsumerCount();
            }
        } catch (Exception ignored) {
        }
        return new RabbitQueueInfoDTO(queueName, true, messages, consumers, dlqName, exchangeName, routingKey, args);
    }

    private String resolveDlqFromArgs(Map<String, Object> arguments) {
        Object dlqKey = arguments.get("x-dead-letter-routing-key");
        return dlqKey != null ? String.valueOf(dlqKey) : null;
    }
}
