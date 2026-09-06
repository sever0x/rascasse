package io.github.sever0x.opentelemetry.serving.messaging;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.RawEvent;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.core.env.PropertySource;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.io.ClassPathResource;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The envelope, produced the way replay produces it and read with the consumer properties this
 * module really ships.
 *
 * <p>The properties are bound out of {@code application.yaml} rather than written out here, because
 * that file is what the test is about. Four keys have to be spelled right for a record to become a
 * {@code RawEvent} - the delegate class, the default type, the type-header switch, and the package
 * of the type itself - and nothing checks any of them at build time. A typo in one is invisible:
 * the deserializer fails, {@code ErrorHandlingDeserializer} parks the failure, the container logs
 * and commits, and the leaderboard stays empty while every other part of the system looks healthy.
 */
class RawEventSerdeTest {

	private static final long SESSION = 9094;

	private static final Instant RUN = Instant.parse("2026-09-06T09:00:00Z");

	private static final Instant EVENT_TIME = Instant.parse("2023-05-28T13:00:00Z");

	@Test
	void readsARecordProducedByReplayUsingTheShippedConsumerProperties() throws IOException {
		RawEvent sent = RawEvent.of(SESSION, RUN, StreamType.POSITION, EVENT_TIME,
				JsonMapper.builder().build().readTree("""
						{"driver_number":1,"position":3,"date":"2023-05-28T13:00:00Z"}"""));

		RecordHeaders headers = new RecordHeaders();
		byte[] wire;
		try (JacksonJsonSerializer<RawEvent> serializer = new JacksonJsonSerializer<>()) {
			wire = serializer.serialize(StreamType.POSITION.topic(), headers, sent);
		}

		RawEvent read;
		try (ErrorHandlingDeserializer<RawEvent> deserializer = new ErrorHandlingDeserializer<>()) {
			deserializer.configure(shippedConsumerProperties(), false);
			read = deserializer.deserialize(StreamType.POSITION.topic(), headers, wire);
		}

		assertThat(read).isEqualTo(sent);
		// Named one by one, because each is a field a listener cannot do its job without.
		assertThat(read.sessionKey()).isEqualTo(SESSION);
		assertThat(read.runId()).isEqualTo(RUN);
		assertThat(read.driverNumber()).isEqualTo(1);
		assertThat(read.type()).isEqualTo(StreamType.POSITION.id());
		assertThat(read.eventTime()).isEqualTo(EVENT_TIME);
		assertThat(read.payload().get("position").asInt()).isEqualTo(3);
	}

	/**
	 * The producer stamps the class it sent in a {@code __TypeId__} header. Serving turns type
	 * headers off and names the type it wants instead, so that a change on the producing side cannot
	 * decide what this module reads. Feed it a header naming a class that is not here: the read must
	 * still answer a {@code RawEvent}, not fail.
	 */
	@Test
	void ignoresTheTypeHeaderTheProducerStamped() throws IOException {
		RawEvent sent = RawEvent.of(SESSION, RUN, StreamType.POSITION, EVENT_TIME,
				JsonMapper.builder().build().readTree("""
						{"driver_number":44,"position":1}"""));

		RecordHeaders headers = new RecordHeaders();
		byte[] wire;
		try (JacksonJsonSerializer<RawEvent> serializer = new JacksonJsonSerializer<>()) {
			wire = serializer.serialize(StreamType.POSITION.topic(), headers, sent);
		}
		headers.remove("__TypeId__");
		headers.add("__TypeId__", "com.example.NoSuchClass".getBytes());

		try (ErrorHandlingDeserializer<RawEvent> deserializer = new ErrorHandlingDeserializer<>()) {
			deserializer.configure(shippedConsumerProperties(), false);
			assertThat(deserializer.deserialize(StreamType.POSITION.topic(), headers, wire)).isEqualTo(sent);
		}
	}

	/** Binds {@code spring.kafka} out of this module's own {@code application.yaml}. */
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
