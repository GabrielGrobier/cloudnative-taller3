package cl.duoc.asyncorders.consumer.notificaciones.config;

import org.springframework.amqp.core.AcknowledgeMode;
import org.springframework.amqp.rabbit.config.SimpleRabbitListenerContainerFactory;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.boot.autoconfigure.amqp.RabbitProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.retry.support.RetryTemplate;

@Configuration
public class RabbitMQConfig {

	@Bean
	MessageConverter jsonMessageConverter() {

		return new Jackson2JsonMessageConverter();
	}

	// Retry explícito del procesamiento, manteniendo ACK/NACK manuales.
	@Bean
	RetryTemplate listenerRetryTemplate(RabbitProperties rabbitProperties) {
		var retry = rabbitProperties.getListener().getSimple().getRetry();
		var builder = RetryTemplate.builder()
				.maxAttempts(retry.isEnabled() ? retry.getMaxAttempts() : 1);
		long interval = retry.getInitialInterval().toMillis();
		if (interval > 0) {
			builder.fixedBackoff(interval);
		} else {
			builder.noBackoff();
		}
		return builder.build();
	}

	@Bean
	SimpleRabbitListenerContainerFactory rabbitListenerContainerFactory(ConnectionFactory connectionFactory) {

		SimpleRabbitListenerContainerFactory factory = new SimpleRabbitListenerContainerFactory();
		factory.setConnectionFactory(connectionFactory);
		factory.setMessageConverter(jsonMessageConverter());
		factory.setAcknowledgeMode(AcknowledgeMode.MANUAL);
		return factory;
	}
}
