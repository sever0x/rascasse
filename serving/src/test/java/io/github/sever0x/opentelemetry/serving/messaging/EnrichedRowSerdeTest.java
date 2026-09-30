package io.github.sever0x.opentelemetry.serving.messaging;

import io.github.sever0x.opentelemetry.event.EnrichedRow;
import io.github.sever0x.opentelemetry.event.Topics;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.core.env.PropertySource;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.io.ClassPathResource;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JacksonJsonSerde;

import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Bytes written the way the producer of {@code leaderboard.enriched} writes them - spring-kafka's
 * {@code JacksonJsonSerde} with {@code noTypeInfo()} and {@code ignoreTypeHeaders()}, the same default
 * mapper on both ends - read with the consumer properties this module ships.
 */
class EnrichedRowSerdeTest {

	private static final Instant RUN = Instant.parse("2026-09-06T09:00:00Z");

	private static final Instant EVENT_TIME = Instant.parse("2023-05-28T13:00:05.500Z");

	@Test
	void readsBytesWrittenByTheEnrichedTopicsSerde() throws IOException {
		EnrichedRow sent = new EnrichedRow(9094, 44, RUN, 3, EVENT_TIME,
				"HAM", "Lewis Hamilton", "Mercedes", "#27F4D2", 2, 1, "+3.201", 12, "1:24.594", "MEDIUM", 8,
				null, null, null, null, null, null, null, null, null, null, null, null);

		RecordHeaders headers = new RecordHeaders();
		byte[] wire;
		try (JacksonJsonSerde<EnrichedRow> serde = new JacksonJsonSerde<>(EnrichedRow.class).noTypeInfo().ignoreTypeHeaders()) {
			wire = serde.serializer().serialize(Topics.LEADERBOARD_ENRICHED, headers, sent);
		}

		EnrichedRow read;
		try (ErrorHandlingDeserializer<EnrichedRow> deserializer = new ErrorHandlingDeserializer<>()) {
			deserializer.configure(shippedConsumerProperties(), false);
			read = deserializer.deserialize(Topics.LEADERBOARD_ENRICHED, headers, wire);
		}

		assertThat(read).isEqualTo(sent);
	}

	private static Map<String, Object> shippedConsumerProperties() throws IOException {
		StandardEnvironment environment = new StandardEnvironment();
		List<PropertySource<?>> sources =
				new YamlPropertySourceLoader().load("application.yaml", new ClassPathResource("application.yaml"));
		sources.forEach(environment.getPropertySources()::addLast);

		KafkaProperties properties = Binder.get(environment)
				.bind("spring.kafka", KafkaProperties.class)
				.orElseThrow(() -> new IllegalStateException("No spring.kafka block in application.yaml"));
		return properties.buildConsumerProperties();
	}
}
