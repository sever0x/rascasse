package io.github.sever0x.opentelemetry.processor;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.BroadcastTick;
import io.github.sever0x.opentelemetry.event.EnrichedRow;
import io.github.sever0x.opentelemetry.event.FeedEvent;
import io.github.sever0x.opentelemetry.event.LapProgress;
import io.github.sever0x.opentelemetry.event.RawEvent;
import io.github.sever0x.opentelemetry.event.SessionResults;
import io.github.sever0x.opentelemetry.event.SessionState;
import io.github.sever0x.opentelemetry.event.Topics;
import io.github.sever0x.opentelemetry.processor.properties.ProcessorProperties;
import io.github.sever0x.opentelemetry.processor.serde.ProcessorSerdes;
import io.github.sever0x.opentelemetry.processor.topology.ProcessorTopology;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.test.TestRecord;

import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/**
 * The whole application topology - the row, the session, the feed and the results - behind a
 * {@code TopologyTestDriver}, fed the way replay feeds Kafka: a driver-keyed record under its driver
 * number, a session-keyed one under its session key.
 */
final class ProcessorDriver implements AutoCloseable {

	private final TopologyTestDriver driver;
	private final Map<StreamType, TestInputTopic<String, RawEvent>> inputs = new EnumMap<>(StreamType.class);
	private final TestOutputTopic<String, SessionState> state;
	private final TestOutputTopic<String, FeedEvent> feed;
	private final TestOutputTopic<String, SessionResults> results;
	private final TestOutputTopic<String, EnrichedRow> leaderboard;
	private final TestOutputTopic<String, LapProgress> laps;
	private final TestInputTopic<String, BroadcastTick> clock;

	ProcessorDriver() {
		Properties properties = new Properties();
		properties.put(StreamsConfig.APPLICATION_ID_CONFIG, "processor-test");
		properties.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:0000");

		driver = new TopologyTestDriver(topology(), properties);
		state = driver.createOutputTopic(Topics.SESSION_STATE, Serdes.String().deserializer(), ProcessorSerdes.sessionState().deserializer());
		feed = driver.createOutputTopic(Topics.SESSION_FEED, Serdes.String().deserializer(), ProcessorSerdes.feedEvent().deserializer());
		results = driver.createOutputTopic(Topics.SESSION_RESULTS, Serdes.String().deserializer(), ProcessorSerdes.sessionResults().deserializer());
		leaderboard = driver.createOutputTopic(Topics.LEADERBOARD_ENRICHED, Serdes.String().deserializer(), ProcessorSerdes.enrichedRow().deserializer());
		laps = driver.createOutputTopic(Topics.SESSION_LAPS, Serdes.String().deserializer(), ProcessorSerdes.lapProgress().deserializer());
		clock = driver.createInputTopic(Topics.BROADCAST_CLOCK, Serdes.String().serializer(), ProcessorSerdes.broadcastTick().serializer());
	}

	/** The topology the application runs, built the way its bean builds it. */
	static Topology topology() {
		StreamsBuilder builder = new StreamsBuilder();
		ProcessorTopology.define(builder, new ProcessorProperties());
		return builder.build();
	}

	void pipe(RawEvent event) {
		StreamType type = StreamType.byId(event.type());
		inputs.computeIfAbsent(type, t -> driver.createInputTopic(t.topic(), Serdes.String().serializer(), ProcessorSerdes.rawEvent().serializer()))
				.pipeInput(keyOf(event), event);
	}

	void pipeAll(List<RawEvent> events) {
		events.forEach(this::pipe);
	}

	/** A tick on {@code broadcast.clock}, keyed by its session as replay keys it. */
	void tick(BroadcastTick tick) {
		clock.pipeInput(String.valueOf(tick.sessionKey()), tick);
	}

	/** A tick as a raw record, for headers the serde must not read. */
	void tick(TestRecord<String, BroadcastTick> tick) {
		clock.pipeInput(tick);
	}

	/** Every {@link SessionState} written so far, with its key; reading drains the topic. */
	List<TestRecord<String, SessionState>> states() {
		return state.readRecordsToList();
	}

	List<SessionState> stateValues() {
		return state.readValuesToList();
	}

	List<TestRecord<String, FeedEvent>> feed() {
		return feed.readRecordsToList();
	}

	List<SessionResults> results() {
		return results.readValuesToList();
	}

	List<EnrichedRow> rows() {
		return leaderboard.readValuesToList();
	}

	/** Every {@link LapProgress} written so far, with its key; reading drains the topic. */
	List<TestRecord<String, LapProgress>> laps() {
		return laps.readRecordsToList();
	}

	static String keyOf(RawEvent event) {
		return event.driverNumber() != null ? String.valueOf(event.driverNumber()) : String.valueOf(event.sessionKey());
	}

	@Override
	public void close() {
		driver.close();
	}
}
