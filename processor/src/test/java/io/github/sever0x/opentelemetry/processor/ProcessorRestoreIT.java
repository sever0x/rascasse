package io.github.sever0x.opentelemetry.processor;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.BestLap;
import io.github.sever0x.opentelemetry.event.EnrichedRow;
import io.github.sever0x.opentelemetry.event.RawEvent;
import io.github.sever0x.opentelemetry.event.SessionResults;
import io.github.sever0x.opentelemetry.event.SessionState;
import io.github.sever0x.opentelemetry.event.Topics;
import io.github.sever0x.opentelemetry.processor.serde.ProcessorSerdes;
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
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsConfig;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.nio.file.Files;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Kills the processor twice during a session and starts it again on the same application id. The
 * stores are in memory, so a restart has nothing local to read and must rebuild every field of the
 * row, the session and the results from the changelogs - which is the only reason they exist.
 *
 * <p>What the rebuilt state is compared against is the same session played once, without a break,
 * through {@code TopologyTestDriver}. A second live run would prove less and take minutes.
 *
 * <p>Practice 1 is the session here: no {@code intervals} at all, enough laps and stints to give every
 * driver a lap count, a tyre and an age to lose, race control with two red flags, weather, and a
 * classification of twenty drivers after the timeline.
 */
@Testcontainers(disabledWithoutDocker = true)
class ProcessorRestoreIT {

	private static final long PRACTICE = 9087;
	private static final Instant RUN = Instant.parse("2026-09-12T10:00:00Z");
	private static final Instant SESSION_START = Instant.parse("2023-05-26T11:30:00Z");
	private static final Set<StreamType> STREAMS = EnumSet.of(StreamType.DRIVERS, StreamType.POSITION, StreamType.LAPS,
			StreamType.STINTS, StreamType.RACE_CONTROL, StreamType.WEATHER);
	private static final List<StreamType> INPUTS = List.of(StreamType.POSITION, StreamType.LAPS, StreamType.STINTS,
			StreamType.DRIVERS, StreamType.RACE_CONTROL, StreamType.WEATHER, StreamType.SESSION_RESULT);

	@Container
	static KafkaContainer kafka = new KafkaContainer("apache/kafka:4.3.1");

	private static Played expected;
	private static Played restored;

	/** What the topology wrote: the last row of each driver, the last session state and results. */
	private record Played(Map<Integer, EnrichedRow> rows, SessionState state, SessionResults results) {
	}

	/**
	 * Plays the session live in three runs of the application: the first stops halfway through the
	 * timeline, the second halfway through the results, the third plays the rest. Every run after the
	 * first starts from the changelogs alone.
	 */
	@BeforeAll
	@Timeout(value = 10, unit = TimeUnit.MINUTES)
	static void playWithTwoBreaks() throws Exception {
		List<RawEvent> timeline = FixtureRace.events(PRACTICE, RUN, SESSION_START, STREAMS);
		List<RawEvent> after = FixtureRace.afterTimeline(PRACTICE, RUN, timeline.getLast().eventTime());
		List<RawEvent> events = new ArrayList<>(timeline);
		events.addAll(after);
		expected = playedInOneGo(events);

		createTopics();
		String applicationId = "restore-" + UUID.randomUUID();
		int halfTimeline = timeline.size() / 2;
		int halfResults = timeline.size() + after.size() / 2;

		produce(events.subList(0, halfTimeline));
		runUntilCaughtUp(applicationId);

		produce(events.subList(halfTimeline, halfResults));
		runUntilCaughtUp(applicationId);

		produce(events.subList(halfResults, events.size()));
		runUntilCaughtUp(applicationId);

		restored = new Played(lastRowPerDriver(), last(Topics.SESSION_STATE, ProcessorSerdes.sessionState().deserializer()),
				last(Topics.SESSION_RESULTS, ProcessorSerdes.sessionResults().deserializer()));
	}

	@Test
	void restoredStateMatchesTheUninterruptedRun() {
		// Driver 1 ends practice on lap 26 in stint 3: lap_start 19, fitted 7 laps old. The age counts
		// from lap 20, the first lap after lap_start, so the comparison below is made on that rule.
		assertThat(expected.rows().get(1)).extracting(EnrichedRow::lapNumber, EnrichedRow::tyre, EnrichedRow::tyreAge)
				.containsExactly(26, "MEDIUM", 13);

		assertThat(restored.rows().keySet()).containsExactlyInAnyOrderElementsOf(expected.rows().keySet());
		expected.rows().forEach((driverNumber, row) -> {
			EnrichedRow actual = restored.rows().get(driverNumber);
			assertThat(actual.positionDelta()).describedAs("positionDelta of driver %d", driverNumber).isEqualTo(row.positionDelta());
			assertThat(actual.tyreAge()).describedAs("tyreAge of driver %d", driverNumber).isEqualTo(row.tyreAge());
			assertThat(actual.tyre()).describedAs("tyre of driver %d", driverNumber).isEqualTo(row.tyre());
			assertThat(actual.lapNumber()).describedAs("lapNumber of driver %d", driverNumber).isEqualTo(row.lapNumber());
			assertThat(actual.lastLap()).describedAs("lastLap of driver %d", driverNumber).isEqualTo(row.lastLap());
		});
	}

	@Test
	void sessionStateAndResultsSurviveARestart() {
		// Practice 1: the fastest lap is driver 55's lap 24.
		assertThat(expected.state().sessionBest()).isEqualTo(new BestLap(55, 24, "1:13.372"));
		assertThat(expected.results().classification()).hasSize(20);

		// The header is left out: on a broker the task takes race control, weather and session-laps from
		// three partitions, in an order the single-partition driver does not reproduce, so which record
		// raised the last version can differ with or without a restart. The fields cannot.
		assertThat(contract(restored.state())).isEqualTo(contract(expected.state()));
		assertThat(restored.state().runId()).isEqualTo(RUN);
		assertThat(restored.results()).isEqualTo(expected.results());
	}

	private static SessionState contract(SessionState state) {
		return new SessionState(state.sessionKey(), state.runId(), 0, Instant.EPOCH, state.phase(), state.qualifyingPart(),
				state.partClock(), state.knockoutFrom(), state.eliminatedFrom(), state.trackFlag(), state.yellowSectors(),
				state.drsEnabled(), state.weather(), state.sessionBest(), state.sessionBestSectors(), state.drivers(),
				state.standingsBefore());
	}

	/** The same records through the driver, in one pass: what the topology writes with no break. */
	private static Played playedInOneGo(List<RawEvent> events) {
		try (ProcessorDriver driver = new ProcessorDriver()) {
			driver.pipeAll(events);
			Map<Integer, EnrichedRow> rows = new LinkedHashMap<>();
			driver.rows().forEach(row -> rows.put(row.driverNumber(), row));
			return new Played(rows, driver.stateValues().getLast(), driver.results().getLast());
		}
	}

	private static void createTopics() throws Exception {
		try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()))) {
			admin.createTopics(List.of(
					new NewTopic(StreamType.POSITION.topic(), 20, (short) 1),
					new NewTopic(StreamType.INTERVALS.topic(), 20, (short) 1),
					new NewTopic(StreamType.LAPS.topic(), 20, (short) 1),
					new NewTopic(StreamType.STINTS.topic(), 20, (short) 1),
					new NewTopic(StreamType.DRIVERS.topic(), 1, (short) 1),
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
					new NewTopic(StreamType.CHAMPIONSHIP_TEAMS_BEFORE.topic(), 1, (short) 1),
					new NewTopic(Topics.LEADERBOARD_ENRICHED, 20, (short) 1),
					new NewTopic(Topics.SESSION_STATE, 1, (short) 1),
					new NewTopic(Topics.SESSION_FEED, 1, (short) 1),
					new NewTopic(Topics.SESSION_RESULTS, 1, (short) 1),
					new NewTopic(Topics.SESSION_LAPS, 1, (short) 1)
			)).all().get(60, TimeUnit.SECONDS);
		}
	}

	/**
	 * Sends every record and fails on the first one the broker did not take. {@code flush()} returns
	 * after a batch expires as well, so without the futures a lost record would only show up later as a
	 * state that differs from the uninterrupted run.
	 */
	private static void produce(List<RawEvent> events) throws Exception {
		Serializer<RawEvent> serializer = ProcessorSerdes.rawEvent().serializer();
		try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(TestProducers.config(kafka.getBootstrapServers()))) {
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
	private static void runUntilCaughtUp(String applicationId) throws Exception {
		Properties properties = new Properties();
		properties.put(StreamsConfig.APPLICATION_ID_CONFIG, applicationId);
		properties.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
		properties.put(StreamsConfig.STATE_DIR_CONFIG, Files.createTempDirectory("restore-it").toString());
		properties.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, 1);
		properties.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 1);
		properties.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 200);
		properties.put(StreamsConfig.consumerPrefix(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG), "earliest");

		try (KafkaStreams streams = new KafkaStreams(ProcessorDriver.topology(), properties)) {
			streams.start();
			Awaitility.await()
					.atMost(Duration.ofMinutes(3))
					.pollDelay(Duration.ofSeconds(2))
					.pollInterval(Duration.ofSeconds(2))
					.until(() -> caughtUp(applicationId));
		}
	}

	/** True once the application's group has committed every offset the input topics hold. */
	private static boolean caughtUp(String applicationId) throws Exception {
		List<String> topics = INPUTS.stream().map(StreamType::topic).toList();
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

	private static Map<Integer, EnrichedRow> lastRowPerDriver() {
		Map<Integer, EnrichedRow> rows = new LinkedHashMap<>();
		read(Topics.LEADERBOARD_ENRICHED, ProcessorSerdes.enrichedRow().deserializer()).forEach(row -> rows.put(row.driverNumber(), row));
		return rows;
	}

	private static <T> T last(String topic, Deserializer<T> deserializer) {
		List<T> values = read(topic, deserializer);
		assertThat(values).as("records on %s", topic).isNotEmpty();
		return values.getLast();
	}

	private static <T> List<T> read(String topic, Deserializer<T> deserializer) {
		Map<String, Object> config = Map.of(
				ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
				ConsumerConfig.GROUP_ID_CONFIG, "reader-" + UUID.randomUUID(),
				ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
				ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
				ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);

		List<T> values = new ArrayList<>();
		try (Consumer<String, byte[]> consumer = new KafkaConsumer<>(config)) {
			consumer.subscribe(List.of(topic));
			for (int idle = 0; idle < 3; ) {
				ConsumerRecords<String, byte[]> records = consumer.poll(Duration.ofSeconds(1));
				if (records.isEmpty()) {
					idle++;
					continue;
				}
				idle = 0;
				for (ConsumerRecord<String, byte[]> record : records) {
					values.add(deserializer.deserialize(topic, record.value()));
				}
			}
		}
		return values;
	}

	private static String keyOf(RawEvent event) {
		return event.driverNumber() != null ? String.valueOf(event.driverNumber()) : String.valueOf(event.sessionKey());
	}
}
