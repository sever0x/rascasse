package io.github.sever0x.rascasse.processor;

import io.github.sever0x.rascasse.data.storage.manifest.StreamType;
import io.github.sever0x.rascasse.event.BestLap;
import io.github.sever0x.rascasse.event.EnrichedRow;
import io.github.sever0x.rascasse.event.FeedEvent;
import io.github.sever0x.rascasse.event.FeedKind;
import io.github.sever0x.rascasse.event.RawEvent;
import io.github.sever0x.rascasse.event.SessionState;
import io.github.sever0x.rascasse.event.Topics;
import io.github.sever0x.rascasse.processor.serde.ProcessorSerdes;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringDeserializer;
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
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Runs the real topology against a Testcontainers Kafka, on the twenty real partitions {@code position}
 * and {@code roster} must agree on, and that {@code session-laps} must bring onto one - the one thing
 * {@code TopologyTestDriver}'s single partition cannot exercise.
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
		try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()))) {
			admin.createTopics(List.of(
					new NewTopic(StreamType.POSITION.topic(), 20, (short) 1),
					new NewTopic(StreamType.INTERVALS.topic(), 20, (short) 1),
					new NewTopic(StreamType.LAPS.topic(), 20, (short) 1),
					new NewTopic(StreamType.STINTS.topic(), 20, (short) 1),
					new NewTopic(StreamType.DRIVERS.topic(), 1, (short) 1),
					new NewTopic(StreamType.SESSIONS.topic(), 1, (short) 1),
					new NewTopic(StreamType.RACE_CONTROL.topic(), 1, (short) 1),
					new NewTopic(StreamType.WEATHER.topic(), 1, (short) 1),
					new NewTopic(StreamType.OVERTAKES.topic(), 1, (short) 1),
					new NewTopic(StreamType.TEAM_RADIO.topic(), 20, (short) 1),
					new NewTopic(StreamType.SESSION_RESULT.topic(), 1, (short) 1),
					new NewTopic(StreamType.STARTING_GRID.topic(), 1, (short) 1),
					new NewTopic(StreamType.CHAMPIONSHIP_DRIVERS.topic(), 1, (short) 1),
					new NewTopic(StreamType.CHAMPIONSHIP_TEAMS.topic(), 1, (short) 1),
					new NewTopic(Topics.BROADCAST_CLOCK, 1, (short) 1),
					new NewTopic(StreamType.CHAMPIONSHIP_DRIVERS_BEFORE.topic(), 1, (short) 1),
					new NewTopic(StreamType.CHAMPIONSHIP_TEAMS_BEFORE.topic(), 1, (short) 1)
			)).all().get(30, TimeUnit.SECONDS);
		}
	}

	private KafkaProducer<String, byte[]> producer;

	@BeforeEach
	void setUpProducer() {
		producer = new KafkaProducer<>(TestProducers.config(kafka.getBootstrapServers()));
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

	@Test
	void sessionLapsRepartitionCollectsAllTwentyPartitionsOntoOne() throws Exception {
		long sessionKey = 9190;
		Instant runId = Instant.parse("2023-05-28T13:00:00Z");
		Instant lapOne = Instant.parse("2023-05-28T13:03:03Z");
		Serializer<RawEvent> serializer = ProcessorSerdes.rawEvent().serializer();

		// Twenty drivers, keyed by driver number, so their laps land on the twenty partitions of
		// laps.raw. Lap 2 opens lap 1; driver 7 is the fastest, at 1:15.007.
		for (int driverNumber = 1; driverNumber <= 20; driverNumber++) {
			double duration = driverNumber == 7 ? 75.007 : 76.0 + driverNumber / 10.0;
			for (int lap = 1; lap <= 2; lap++) {
				RawEvent event = RawEvents.laps(sessionKey, runId, driverNumber, lapOne.plusSeconds(80L * (lap - 1)), lap, duration);
				producer.send(new ProducerRecord<>(StreamType.LAPS.topic(), String.valueOf(driverNumber),
						serializer.serialize(StreamType.LAPS.topic(), event)));
			}
		}
		producer.flush();

		try (Consumer<String, SessionState> consumer = consumer(ProcessorSerdes.sessionState().deserializer())) {
			consumer.subscribe(List.of(Topics.SESSION_STATE));
			SessionState[] latest = {null};
			Awaitility.await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
				consumer.poll(Duration.ofMillis(200)).forEach(record -> {
					if (record.key().equals(String.valueOf(sessionKey))) {
						latest[0] = record.value();
					}
				});
				assertThat(latest[0]).isNotNull();
				assertThat(latest[0].drivers()).hasSize(20);
			});
			assertThat(latest[0].sessionBest()).isEqualTo(new BestLap(7, 1, "1:15.007"));
		}

		try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()))) {
			String repartition = "f1-processor-session-laps-repartition";
			TopicDescription description = admin.describeTopics(List.of(repartition))
					.allTopicNames().get(30, TimeUnit.SECONDS).get(repartition);
			assertThat(description.partitions()).hasSize(1);
		}
	}

	@Test
	void pitStopFeedEventArrivesAfterTheDriverStintChanges() {
		long sessionKey = 9191;
		Instant runId = Instant.parse("2023-05-28T13:00:00Z");
		Serializer<RawEvent> serializer = ProcessorSerdes.rawEvent().serializer();
		RawEvent first = RawEvents.stints(sessionKey, runId, 1, Instant.parse("2023-05-28T13:03:03Z"), 1, 1, 55, "MEDIUM", 0);
		RawEvent second = RawEvents.stints(sessionKey, runId, 1, Instant.parse("2023-05-28T14:15:42.427Z"), 2, 55, 78, "INTERMEDIATE", 0);
		for (RawEvent stint : List.of(first, second)) {
			producer.send(new ProducerRecord<>(StreamType.STINTS.topic(), "1", serializer.serialize(StreamType.STINTS.topic(), stint)));
		}
		producer.flush();

		List<FeedEvent> pitStops = new ArrayList<>();
		try (Consumer<String, FeedEvent> consumer = consumer(ProcessorSerdes.feedEvent().deserializer())) {
			consumer.subscribe(List.of(Topics.SESSION_FEED));
			Awaitility.await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
				consumer.poll(Duration.ofMillis(200)).forEach(record -> {
					if (record.key().equals(String.valueOf(sessionKey))) {
						pitStops.add(record.value());
					}
				});
				assertThat(pitStops).hasSize(1);
			});
		}
		FeedEvent pitStop = pitStops.getFirst();
		assertThat(pitStop.kind()).isEqualTo(FeedKind.PIT_STOP);
		assertThat(pitStop.driverNumbers()).containsExactly(1);
		assertThat(pitStop.lapNumber()).isEqualTo(55);
		assertThat(pitStop.compound()).isEqualTo("INTERMEDIATE");
		assertThat(pitStop.eventTime()).isEqualTo(second.eventTime());

		// The row of the same driver shows the stop as well, from the same stints record.
		try (Consumer<String, EnrichedRow> consumer = enrichedConsumer()) {
			consumer.subscribe(List.of(Topics.LEADERBOARD_ENRICHED));
			Awaitility.await().atMost(Duration.ofSeconds(60)).untilAsserted(() ->
					assertThat(consumer.poll(Duration.ofMillis(200)).records(Topics.LEADERBOARD_ENRICHED))
							.anyMatch(record -> record.key().equals(sessionKey + ":1") && Integer.valueOf(1).equals(record.value().pitStops())
									&& "INTERMEDIATE".equals(record.value().tyre())));
		}
	}

	@Test
	void sessionTopicsHaveOnePartitionAndDeletePolicy() {
		// The broker answers for a topic a moment after the admin created it, and this test can be the
		// first to run after the context starts.
		try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()))) {
			for (String topic : List.of(Topics.SESSION_STATE, Topics.SESSION_FEED, Topics.SESSION_RESULTS, Topics.SESSION_LAPS)) {
				Awaitility.await().atMost(Duration.ofSeconds(30)).ignoreExceptions().untilAsserted(() -> {
					TopicDescription description = admin.describeTopics(List.of(topic))
							.allTopicNames().get(30, TimeUnit.SECONDS).get(topic);
					assertThat(description.partitions()).as(topic).hasSize(1);

					ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, topic);
					Config config = admin.describeConfigs(List.of(resource)).all().get(30, TimeUnit.SECONDS).get(resource);
					assertThat(config.get("cleanup.policy").value()).as(topic).isEqualTo("delete");
				});
			}
		}
	}

	private <T> Consumer<String, T> consumer(Deserializer<T> deserializer) {
		Map<String, Object> props = new HashMap<>();
		props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
		props.put(ConsumerConfig.GROUP_ID_CONFIG, "it-session-" + UUID.randomUUID());
		props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
		return new KafkaConsumer<>(props, new StringDeserializer(), deserializer);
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
