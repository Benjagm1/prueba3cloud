package com.hospital.service;

import com.rabbitmq.client.Channel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Service;

import java.io.IOException;

/**
 * Consumidor de notificaciones RabbitMQ con ACK manual y enrutamiento hacia DLQ ante fallos.
 */
@Service
public class RabbitNotificationConsumer {

    private static final Logger log = LoggerFactory.getLogger(RabbitNotificationConsumer.class);

    @RabbitListener(queues = "${rabbitmq.queues.notifications}")
    public void handleNotification(
            String message,
            Channel channel,
            @Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag) throws IOException {

        try {
            log.info("[RABBITMQ CONSUMER] Mensaje recibido: {}", message);

            if (message != null && message.toUpperCase().contains("FALLA")) {
                log.warn("[RABBITMQ CONSUMER] Error detectado en mensaje. Enviando basicNack(requeue=false) hacia DLQ.");
                channel.basicNack(deliveryTag, false, false);
                return;
            }

            channel.basicAck(deliveryTag, false);
            log.info("[RABBITMQ CONSUMER] Mensaje confirmado con ACK manual (tag={}).", deliveryTag);
        } catch (Exception ex) {
            log.error("[RABBITMQ CONSUMER] Excepción procesando mensaje, redirigiendo a DLQ: {}", ex.getMessage());
            channel.basicNack(deliveryTag, false, false);
        }
    }
}
