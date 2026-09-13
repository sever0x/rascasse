package io.github.sever0x.opentelemetry.processor;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.EnrichedRow;
import io.github.sever0x.opentelemetry.event.RawEvent;
import io.github.sever0x.opentelemetry.event.Topics;
import io.github.sever0x.opentelemetry.processor.properties.ProcessorProperties;
import io.github.sever0x.opentelemetry.processor.serde.ProcessorSerdes;
import io.github.sever0x.opentelemetry.processor.topology.LeaderboardTopology;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.nio.file.Files;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Kills the processor halfway through a session and starts it again on the same application id. The
 * store is in memory, so a restart has nothing local to read and must rebuild every field from the
 * changelog - which is the only reason the changelog exists.
 *
 * <p>What the rebuilt state is compared against is the same session played once, without the break,
 * through {@code TopologyTestDriver}. A second live run would prove less and take minutes.
 *
 * <p>Practice 1 is the session here: 1661 records, no {@code intervals} at all, and enough laps and
 * stints to give every driver a lap count, a tyre and an age to lose.
 */
@Testcontainers(disabledWithoutDocker = true)
class ProcessorRestoreIT {

	private static final long PRACTICE = 9087;
	private static final Instant RUN = Instant.parse("2026-09-12T10:00:00Z");
	private static final Instant SESSION_START = Instant.parse("2023-05-26T11:30:00Z");

	@Container
	static KafkaContainer kafka = new KafkaContainer("apache/kafka:4.3.1");

	@Test
	@Timeout(value = 10, unit = TimeUnit.MINUTES)
	void restoredStateMatchesTheUninterruptedRun() throws Exception {
		List<RawEvent> events = FixtureRace.events(PRACTICE, RUN, SESSION_START, false);
		Map<Integer, EnrichedRow> expected = playedInOneGo(events);

		createTopics();
		String applicationId = "restore-" + UUID.randomUUID();
		int half = events.size() / 2;

		produce(events.subList(0, half));
		runUntilCaughtUp(applicationId);

		produce(events.subList(half, events.size()));
		runUntilCaughtUp(applicationId);

		Map<Integer, EnrichedRow> restored = lastRowPerDriver();

		assertThat(restored.keySet()).containsExactlyInAnyOrderElementsOf(expected.keySet());
		expected.forEach((driverNumber, row) -> {
			EnrichedRow actual = restored.get(driverNumber);
			assertThat(actual.positionDelta()).describedAs("positionDelta of driver %d", driverNumber).isEqualTo(row.positionDelta());
			assertThat(actual.tyreAge()).describedAs("tyreAge of driver %d", driverNumber).isEqualTo(row.tyreAge());
			assertThat(actual.tyre()).describedAs("tyre of driver %d", driverNumber).isEqualTo(row.tyre());
			assertThat(actual.lapNumber()).describedAs("lapNumber of driver %d", driverNumber).isEqualTo(row.lapNumber());
			assertThat(actual.lastLap()).describedAs("lastLap of driver %d", driverNumber).isEqualTo(row.lastLap());
		});
	}

	/** The same records through the driver, in one pass: what the state would be with no break. */
	private static Map<Integer, EnrichedRow> playedInOneGo(List<RawEvent> events) {
		StreamsBuilder builder = new StreamsBuilder();
		LeaderboardTopology.define(builder, new ProcessorProperties());

		Properties properties = new Properties();
		properties.put(StreamsConfig.APPLICATION_ID_CONFIG, "restore-expectation");
		properties.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:0000");

		Map<Integer, EnrichedRow> rows = new LinkedHashMap<>();
		try (TopologyTestDriver driver = new TopologyTestDriver(builder.build(), properties)) {
			Map<StreamType, TestInputTopic<String, RawEvent>> topics = Map.of(
					StreamType.POSITION, inputTopic(driver, StreamType.POSITION),
					StreamType.LAPS, inputTopic(driver, StreamType.LAPS),
					StreamType.STINTS, inputTopic(driver, StreamType.STINTS),
					StreamType.DRIVERS, inputTopic(driver, StreamType.DRIVERS));
			for (RawEvent event : events) {
				topics.get(StreamType.byId(event.type())).pipeInput(keyOf(event), event);
			}
			driver.createOutputTopic(Topics.LEADERBOARD_ENRICHED, Serdes.String().deserializer(),
							ProcessorSerdes.enrichedRow().deserializer())
					.readValuesToList()
					.forEach(row -> rows.put(row.driverNumber(), row));
		}
		return rows;
	}

	private static TestInputTopic<String, RawEvent> inputTopic(TopologyTestDriver driver, StreamType type) {
		return driver.createInputTopic(type.topic(), Serdes.String().serializer(), ProcessorSerdes.rawEvent().serializer());
	}

	private void createTopics() throws Exception {
		BrokerTopics.createAndAwaitLeaders(kafka.getBootstrapServers(), List.of(
				new NewTopic(StreamType.POSITION.topic(), 20, (short) 1),
				new NewTopic(StreamType.INTERVALS.topic(), 20, (short) 1),
				new NewTopic(StreamType.LAPS.topic(), 20, (short) 1),
				new NewTopic(StreamType.STINTS.topic(), 20, (short) 1),
				new NewTopic(StreamType.DRIVERS.topic(), 1, (short) 1),
				new NewTopic(Topics.LEADERBOARD_ENRICHED, 20, (short) 1)));
	}

	/**
	 * Sends every record and fails on the first one the broker did not take. {@code flush()} returns
	 * after a batch expires as well, so without the futures a lost record would only show up later as a
	 * state that differs from the uninterrupted run.
	 */
	private void produce(List<RawEvent> events) throws Exception {
		Serializer<RawEvent> serializer = ProcessorSerdes.rawEvent().serializer();
		Map<String, Object> config = Map.of(
				ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
				ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
				ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class,
				ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 60_000);
		try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(config)) {
			List<Future<RecordMetadata>> sent = new ArrayList<>(events.size());
			for (RawEvent event : events) {
				String topic = StreamType.byId(event.type()).topic();
				sent.add(producer.send(new ProducerRecord<>(topic, keyOf(event), serializer.serialize(topic, event))));
			}
			producer.flush();
			for (Future<RecordMetadata> future : sent) {
				future.get(90, TimeUnit.SECONDS);
			}
		}
	}

	/**
	 * Starts the application, waits until it has consumed every record produced so far, and closes
	 * it. The store is in memory, so closing is what makes the next start read the changelog.
	 *
	 * <p>Waiting on the group's own committed offsets, not on the output topic going quiet: during a
	 * restore the application produces nothing for seconds, and a quiet output would read as "done"
	 * while half the session was still unread.
	 */
	private void runUntilCaughtUp(String applicationId) throws Exception {
		StreamsBuilder builder = new StreamsBuilder();
		LeaderboardTopology.define(builder, new ProcessorProperties());

		Properties properties = new Properties();
		properties.put(StreamsConfig.APPLICATION_ID_CONFIG, applicationId);
		properties.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
		properties.put(StreamsConfig.STATE_DIR_CONFIG, Files.createTempDirectory("restore-it").toString());
		properties.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, 1);
		properties.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 1);
		properties.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 200);
		properties.put(StreamsConfig.consumerPrefix(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG), "earliest");

		try (KafkaStreams streams = new KafkaStreams(builder.build(), properties)) {
			streams.start();
			Awaitility.await()
					.atMost(Duration.ofMinutes(3))
					.pollDelay(Duration.ofSeconds(2))
					.pollInterval(Duration.ofSeconds(2))
					.until(() -> caughtUp(applicationId));
		}
	}

	/** True once the application's group has committed every offset the input topics hold. */
	private boolean caughtUp(String applicationId) throws Exception {
		List<String> topics = List.of(StreamType.POSITION.topic(), StreamType.LAPS.topic(),
				StreamType.STINTS.topic(), StreamType.DRIVERS.topic());
		Map<String, Object> config = Map.of(
				ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
				ConsumerConfig.GROUP_ID_CONFIG, "lag-" + UUID.randomUUID(),
				ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
				ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);

		Map<TopicPartition, OffsetAndMetadata> committed;
		try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()))) {
			committed = admin.listConsumerGroupOffsets(applicationId)
					.partitionsToOffsetAndMetadata()
					.get(30, TimeUnit.SECONDS);
		}

		try (Consumer<String, byte[]> consumer = new KafkaConsumer<>(config)) {
			List<TopicPartition> partitions = new ArrayList<>();
			for (String topic : topics) {
				consumer.partitionsFor(topic).forEach(info -> partitions.add(new TopicPartition(topic, info.partition())));
			}
			Map<TopicPartition, Long> end = consumer.endOffsets(partitions);
			for (Map.Entry<TopicPartition, Long> partition : end.entrySet()) {
				long target = partition.getValue();
				if (target == 0) {
					continue;
				}
				OffsetAndMetadata offset = committed.get(partition.getKey());
				if (offset == null || offset.offset() < target) {
					return false;
				}
			}
		}
		return true;
	}

	private Map<Integer, EnrichedRow> lastRowPerDriver() {
		Map<Integer, EnrichedRow> rows = new LinkedHashMap<>();
		readRows().forEach(row -> rows.put(row.driverNumber(), row));
		return rows;
	}

	private List<EnrichedRow> readRows() {
		Deserializer<EnrichedRow> deserializer = ProcessorSerdes.enrichedRow().deserializer();
		Map<String, Object> config = Map.of(
				ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
				ConsumerConfig.GROUP_ID_CONFIG, "reader-" + UUID.randomUUID(),
				ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
				ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
				ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);

		List<EnrichedRow> rows = new ArrayList<>();
		try (Consumer<String, byte[]> consumer = new KafkaConsumer<>(config)) {
			consumer.subscribe(List.of(Topics.LEADERBOARD_ENRICHED));
			for (int idle = 0; idle < 3; ) {
				ConsumerRecords<String, byte[]> records = consumer.poll(Duration.ofSeconds(1));
				if (records.isEmpty()) {
					idle++;
					continue;
				}
				idle = 0;
				for (ConsumerRecord<String, byte[]> record : records) {
					rows.add(deserializer.deserialize(Topics.LEADERBOARD_ENRICHED, record.value()));
				}
			}
		}
		return rows;
	}

	private static String keyOf(RawEvent event) {
		return event.driverNumber() != null ? String.valueOf(event.driverNumber()) : String.valueOf(event.sessionKey());
	}
}
