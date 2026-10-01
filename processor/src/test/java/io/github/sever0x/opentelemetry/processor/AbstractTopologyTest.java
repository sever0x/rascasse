package io.github.sever0x.opentelemetry.processor;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.EnrichedRow;
import io.github.sever0x.opentelemetry.event.RawEvent;
import io.github.sever0x.opentelemetry.event.Topics;
import io.github.sever0x.opentelemetry.processor.properties.ProcessorProperties;
import io.github.sever0x.opentelemetry.processor.serde.ProcessorSerdes;
import io.github.sever0x.opentelemetry.processor.state.DriverState;
import io.github.sever0x.opentelemetry.processor.topology.EnrichProcessor;
import io.github.sever0x.opentelemetry.processor.topology.LeaderboardTopology;
import io.github.sever0x.opentelemetry.processor.topology.RawSources;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.state.KeyValueStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;

import java.util.Properties;

/** Wires a fresh {@code TopologyTestDriver} around {@link LeaderboardTopology} for every test method. */
abstract class AbstractTopologyTest {

	private TopologyTestDriver driver;

	TestInputTopic<String, RawEvent> position;
	TestInputTopic<String, RawEvent> drivers;
	TestInputTopic<String, RawEvent> intervals;
	TestInputTopic<String, RawEvent> laps;
	TestInputTopic<String, RawEvent> stints;
	TestOutputTopic<String, EnrichedRow> leaderboard;

	@BeforeEach
	void setUpTopology() {
		StreamsBuilder builder = new StreamsBuilder();
		LeaderboardTopology.define(builder, new RawSources(builder), new ProcessorProperties());

		Properties properties = new Properties();
		properties.put(StreamsConfig.APPLICATION_ID_CONFIG, "processor-test");
		properties.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:0000");

		driver = new TopologyTestDriver(builder.build(), properties);
		position = driver.createInputTopic(StreamType.POSITION.topic(), Serdes.String().serializer(), ProcessorSerdes.rawEvent().serializer());
		drivers = driver.createInputTopic(StreamType.DRIVERS.topic(), Serdes.String().serializer(), ProcessorSerdes.rawEvent().serializer());
		intervals = driver.createInputTopic(StreamType.INTERVALS.topic(), Serdes.String().serializer(), ProcessorSerdes.rawEvent().serializer());
		laps = driver.createInputTopic(StreamType.LAPS.topic(), Serdes.String().serializer(), ProcessorSerdes.rawEvent().serializer());
		stints = driver.createInputTopic(StreamType.STINTS.topic(), Serdes.String().serializer(), ProcessorSerdes.rawEvent().serializer());
		leaderboard = driver.createOutputTopic(Topics.LEADERBOARD_ENRICHED, Serdes.String().deserializer(), ProcessorSerdes.enrichedRow().deserializer());
	}

	@AfterEach
	void tearDownTopology() {
		driver.close();
	}

	KeyValueStore<String, DriverState> stateStore() {
		return driver.getKeyValueStore(EnrichProcessor.STORE_NAME);
	}
}
