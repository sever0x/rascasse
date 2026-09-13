package io.github.sever0x.opentelemetry.processor.config;

import io.github.sever0x.opentelemetry.event.Topics;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.streams.StreamsConfig;
import org.springframework.boot.kafka.autoconfigure.KafkaConnectionDetails;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.StreamsBuilderFactoryBeanConfigurer;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.streams.RecoveringDeserializationExceptionHandler;

import java.util.Map;
import java.util.Properties;

/**
 * A record the topology's serdes cannot read - {@code RawEvent} without a {@code runId}, or plain
 * garbage bytes - never reaches {@link io.github.sever0x.opentelemetry.processor.topology.EnrichProcessor};
 * this recovers it to {@code processor.dlt} instead of failing the stream thread.
 *
 * <p>An exception thrown inside {@code EnrichProcessor} itself is a different failure mode
 * ({@code processing.exception.handler}, left at its default {@code LogAndFailProcessingExceptionHandler}
 * here), so {@code EnrichProcessor} must never let a missing field or a wrong type escape as an
 * exception - it logs and drops the record instead.
 */
@Configuration
public class DeadLetterConfig {

	@Bean
	public StreamsBuilderFactoryBeanConfigurer deserializationDeadLetterConfigurer(KafkaTemplate<byte[], byte[]> dltKafkaTemplate) {
		DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(dltKafkaTemplate,
				(record, exception) -> new TopicPartition(Topics.PROCESSOR_DLT, -1));

		// getStreamsConfiguration() hands back a clone (spring-kafka 4.1.1,
		// StreamsBuilderFactoryBean.getStreamsConfiguration): mutating it is a no-op unless the
		// mutated Properties is handed back with setStreamsConfiguration.
		return factoryBean -> {
			Properties streamsConfiguration = factoryBean.getStreamsConfiguration();
			if (streamsConfiguration == null) {
				streamsConfiguration = new Properties();
			}
			streamsConfiguration.put(StreamsConfig.DESERIALIZATION_EXCEPTION_HANDLER_CLASS_CONFIG,
					RecoveringDeserializationExceptionHandler.class);
			streamsConfiguration.put(RecoveringDeserializationExceptionHandler.RECOVERER, recoverer);
			factoryBean.setStreamsConfiguration(streamsConfiguration);
		};
	}

	/**
	 * A plain-bytes producer for the recoverer: the record that failed deserialization is, by
	 * definition, bytes the topology's own serdes could not turn into an object, so the dead letter is
	 * published as-is rather than re-encoded.
	 *
	 * <p>{@code KafkaProperties.buildProducerProperties()} alone carries only {@code spring.kafka.*} as
	 * configured; it does not fold in a {@code KafkaConnectionDetails} override (Testcontainers'
	 * {@code @ServiceConnection} is one), which Boot's own producer factory bean applies as a second,
	 * separate step. Skipping it here would point this producer at the configured bootstrap servers
	 * instead of the ones actually in use.
	 *
	 * <p>The factory is a bean of its own so the context closes its producer. A {@code KafkaTemplate}
	 * built on a factory it did not create does not close that factory, and the producer would outlive
	 * the context. The bean also replaces Boot's own producer factory, which nothing here uses.
	 */
	@Bean
	public DefaultKafkaProducerFactory<byte[], byte[]> dltProducerFactory(KafkaProperties kafkaProperties,
			KafkaConnectionDetails connectionDetails) {
		Map<String, Object> producerProperties = kafkaProperties.buildProducerProperties();
		producerProperties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, connectionDetails.getProducer().getBootstrapServers());
		producerProperties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
		producerProperties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
		return new DefaultKafkaProducerFactory<>(producerProperties);
	}

	@Bean
	public KafkaTemplate<byte[], byte[]> dltKafkaTemplate(DefaultKafkaProducerFactory<byte[], byte[]> dltProducerFactory) {
		return new KafkaTemplate<>(dltProducerFactory);
	}
}
