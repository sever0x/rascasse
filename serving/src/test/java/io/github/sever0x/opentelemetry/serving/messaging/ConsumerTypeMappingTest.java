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

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The deserializer this module really ships, bound out of {@code application.yaml} rather than
 * written out here - see {@code RawEventSerdeTest}'s successor rationale: the four keys that decide
 * what a record becomes are a build-time no-op if any is wrong, and only a bound test catches a typo.
 */
class ConsumerTypeMappingTest {

	@Test
	void readsJsonBytesIntoAnEnrichedRowUsingTheShippedProperties() throws IOException {
		String json = """
				{"sessionKey":9094,"driverNumber":44,"runId":"2026-09-06T09:00:00Z","version":3,
				"eventTime":"2023-05-28T13:00:05.500Z","code":"HAM","fullName":"Lewis Hamilton",
				"teamName":"Mercedes","teamColour":"#27F4D2","position":2,"positionDelta":1,
				"gapToLeader":"+3.201","lapNumber":12,"lastLap":"1:24.594","tyre":"MEDIUM","tyreAge":8}""";

		try (ErrorHandlingDeserializer<EnrichedRow> deserializer = new ErrorHandlingDeserializer<>()) {
			deserializer.configure(shippedConsumerProperties(), false);
			EnrichedRow row = deserializer.deserialize(Topics.LEADERBOARD_ENRICHED, new RecordHeaders(),
					json.getBytes(StandardCharsets.UTF_8));

			assertThat(row.position()).isEqualTo(2);
			assertThat(row.code()).isEqualTo("HAM");
			assertThat(row.driverNumber()).isEqualTo(44);
		}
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
