package io.github.sever0x.opentelemetry.processor;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.EnrichedRow;
import io.github.sever0x.opentelemetry.event.RawEvent;
import io.github.sever0x.opentelemetry.event.Topics;
import io.github.sever0x.opentelemetry.processor.serde.ProcessorSerdes;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.test.annotation.DirtiesContext;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Runs the real topology against a Testcontainers Kafka, on the twenty real partitions {@code position}
 * and {@code roster} must agree on - the one thing {@code TopologyTestDriver}'s single partition cannot
 * exercise.
 *
 * <p>The context is closed with the class. The test context cache would otherwise keep the topology
 * running for the rest of the JVM, retrying a broker that stopped with this class and filling the log
 * of every test after it.
 */
@Testcontainers(disabledWithoutDocker = true)
@SpringBootTest
@DirtiesContext
class ProcessorTopologyIT {

	@Container
	@ServiceConnection
	static KafkaContainer kafka = new KafkaContainer("apache/kafka:4.3.1");

	@BeforeAll
	static void createSourceTopics() throws Exception {
		BrokerTopics.createAndAwaitLeaders(kafka.getBootstrapServers(), List.of(
				new NewTopic(StreamType.POSITION.topic(), 20, (short) 1),
				new NewTopic(StreamType.INTERVALS.topic(), 20, (short) 1),
				new NewTopic(StreamType.LAPS.topic(), 20, (short) 1),
				new NewTopic(StreamType.STINTS.topic(), 20, (short) 1),
				new NewTopic(StreamType.DRIVERS.topic(), 1, (short) 1)));
	}

	private KafkaProducer<String, byte[]> producer;

	@BeforeEach
	void setUpProducer() {
		Map<String, Object> producerProps = Map.of(
				ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
				ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
				ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
		producer = new KafkaProducer<>(producerProps);
	}

	@AfterEach
	void closeProducer() {
		producer.close();
	}

	@Test
	void rosterAndPositionOfSameDriverMergeIntoOneRow() {
		long sessionKey = 9094;
		Instant runId = Instant.parse("2023-05-28T13:00:00Z");
		Serializer<RawEvent> rawEventSerializer = ProcessorSerdes.rawEvent().serializer();

		for (int driverNumber = 1; driverNumber <= 20; driverNumber++) {
			RawEvent roster = RawEvents.roster(sessionKey, runId, driverNumber, runId,
					"D" + driverNumber, "Driver " + driverNumber, "Team " + driverNumber, "#FFFFFF");
			RawEvent position = RawEvents.position(sessionKey, runId, driverNumber, runId.plusSeconds(1), driverNumber);

			producer.send(new ProducerRecord<>(StreamType.DRIVERS.topic(), String.valueOf(sessionKey),
					rawEventSerializer.serialize(StreamType.DRIVERS.topic(), roster)));
			producer.send(new ProducerRecord<>(StreamType.POSITION.topic(), String.valueOf(driverNumber),
					rawEventSerializer.serialize(StreamType.POSITION.topic(), position)));
		}
		producer.flush();

		Map<Integer, EnrichedRow> latestByDriver = new HashMap<>();
		try (Consumer<String, EnrichedRow> consumer = enrichedConsumer()) {
			consumer.subscribe(List.of(Topics.LEADERBOARD_ENRICHED));
			Awaitility.await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
				consumer.poll(Duration.ofMillis(200)).forEach(record -> latestByDriver.put(record.value().driverNumber(), record.value()));
				for (int driverNumber = 1; driverNumber <= 20; driverNumber++) {
					EnrichedRow row = latestByDriver.get(driverNumber);
					assertThat(row).as("driver %d", driverNumber).isNotNull();
					assertThat(row.fullName()).as("driver %d fullName", driverNumber).isNotNull();
					assertThat(row.position()).as("driver %d position", driverNumber).isNotNull();
				}
			});
		}
	}

	@Test
	void recordWithoutRunIdGoesToTheDeadLetterTopic() {
		producer.send(new ProducerRecord<>(StreamType.POSITION.topic(), "44",
				"""
				{"sessionKey":9094,"driverNumber":44,"type":"position","eventTime":"2023-05-28T13:00:05Z","payload":{}}"""
						.getBytes(StandardCharsets.UTF_8)));
		producer.flush();

		try (Consumer<String, byte[]> dlt = dltConsumer()) {
			dlt.subscribe(List.of(Topics.PROCESSOR_DLT));
			Awaitility.await().atMost(Duration.ofSeconds(60))
					.untilAsserted(() -> assertThat(dlt.poll(Duration.ofMillis(200)).count()).isGreaterThan(0));
		}

		Instant runId = Instant.parse("2023-05-28T13:05:00Z");
		producer.send(new ProducerRecord<>(StreamType.POSITION.topic(), "45",
				ProcessorSerdes.rawEvent().serializer().serialize(StreamType.POSITION.topic(),
						RawEvents.position(9096, runId, 45, runId, 1))));
		producer.flush();

		try (Consumer<String, EnrichedRow> consumer = enrichedConsumer()) {
			consumer.subscribe(List.of(Topics.LEADERBOARD_ENRICHED));
			Awaitility.await().atMost(Duration.ofSeconds(60)).untilAsserted(() ->
					assertThat(consumer.poll(Duration.ofMillis(200)).records(Topics.LEADERBOARD_ENRICHED))
							.anyMatch(record -> record.value().driverNumber() == 45));
		}
	}

	@Test
	void enrichedTopicHasTwentyPartitionsAndDeletePolicy() throws Exception {
		try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()))) {
			TopicDescription description = admin.describeTopics(List.of(Topics.LEADERBOARD_ENRICHED))
					.allTopicNames().get(30, TimeUnit.SECONDS).get(Topics.LEADERBOARD_ENRICHED);
			assertThat(description.partitions()).hasSize(20);

			ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, Topics.LEADERBOARD_ENRICHED);
			Config config = admin.describeConfigs(List.of(resource)).all().get(30, TimeUnit.SECONDS).get(resource);
			assertThat(config.get("cleanup.policy").value()).isEqualTo("delete");
		}
	}

	private Consumer<String, EnrichedRow> enrichedConsumer() {
		Map<String, Object> props = new HashMap<>();
		props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
		props.put(ConsumerConfig.GROUP_ID_CONFIG, "it-enriched-" + UUID.randomUUID());
		props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
		return new KafkaConsumer<>(props, new StringDeserializer(), ProcessorSerdes.enrichedRow().deserializer());
	}

	private Consumer<String, byte[]> dltConsumer() {
		Map<String, Object> props = new HashMap<>();
		props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
		props.put(ConsumerConfig.GROUP_ID_CONFIG, "it-dlt-" + UUID.randomUUID());
		props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
		return new KafkaConsumer<>(props, new StringDeserializer(), new ByteArrayDeserializer());
	}
}
