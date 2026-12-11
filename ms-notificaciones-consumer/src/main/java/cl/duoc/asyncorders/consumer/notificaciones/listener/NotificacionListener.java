package cl.duoc.asyncorders.consumer.notificaciones.listener;

import java.io.IOException;

import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;
import org.springframework.retry.support.RetryTemplate;

import com.rabbitmq.client.Channel;

import cl.duoc.asyncorders.consumer.notificaciones.dto.VentaMensaje;
import cl.duoc.asyncorders.consumer.notificaciones.service.NotificacionService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@Component
@RequiredArgsConstructor
public class NotificacionListener {

	private final NotificacionService notificacionService;
	private final RetryTemplate listenerRetryTemplate;

	/**
	 * Listener que consume mensajes de la cola de notificaciones
	 */
	@RabbitListener(queues = "${rabbitmq.queue.notificaciones}")
	public void procesarMensajeNotificacion(VentaMensaje mensaje, Message message, Channel channel) throws IOException {
		long deliveryTag = message.getMessageProperties().getDeliveryTag();

		log.info("Mensaje recibido en cola.notificaciones");
		log.info("VentaID: {}, Cliente: {}, Email: {}, Tipo: {}", mensaje.getVentaId(), mensaje.getCliente(),
				mensaje.getEmail(), mensaje.getTipoMensaje());

		try {
			listenerRetryTemplate.execute(context -> {
				log.info("Intento {} de procesamiento. VentaID={}",
						context.getRetryCount() + 1, mensaje.getVentaId());
				notificacionService.enviarNotificacion(mensaje);
				return null;
			});
		} catch (Exception e) {
			log.error("Procesamiento fallido después de los intentos configurados: {}", e.getMessage());
			// Rechazar sin reencolar; RabbitMQ enruta el mensaje a la DLQ.
			channel.basicNack(deliveryTag, false, false);
			log.warn("Mensaje rechazado y enviado a DLQ");
			return;
		}

		// Confirmar solo cuando el procesamiento haya terminado correctamente.
		channel.basicAck(deliveryTag, false);
		log.info("Mensaje procesado y confirmado (ACK)");
	}

	/**
	 * Listener que monitorea la Dead Letter Queue de notificaciones
	 */
	// Mantener los mensajes fallidos disponibles para revisión manual.
	@RabbitListener(queues = "${rabbitmq.queue.notificaciones.dlq}", autoStartup = "false")
	public void procesarMensajesDlq(VentaMensaje mensaje, Message message, Channel channel) {
		long deliveryTag = message.getMessageProperties().getDeliveryTag();

		log.error("Mensaje en DLQ - cola.notificaciones.dlq");
		log.error("VentaID: {}, Cliente: {}, Email: {}", mensaje.getVentaId(), mensaje.getCliente(),
				mensaje.getEmail());
		log.error("Este mensaje requiere revisión manual");

		try {

			channel.basicAck(deliveryTag, false);
			log.info("Mensaje DLQ confirmado");
		} catch (IOException e) {
			log.error("Error al confirmar mensaje DLQ: {}", e.getMessage());
		}
	}
}
