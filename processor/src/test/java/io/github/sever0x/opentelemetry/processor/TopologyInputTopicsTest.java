package io.github.sever0x.opentelemetry.processor;

import io.github.sever0x.opentelemetry.processor.properties.ProcessorProperties;
import io.github.sever0x.opentelemetry.processor.topology.LeaderboardTopology;
import io.github.sever0x.opentelemetry.processor.topology.RawSources;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.TopologyDescription;
import org.junit.jupiter.api.Test;

import java.util.Set;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

class TopologyInputTopicsTest {

	private Set<String> sourceTopics() {
		StreamsBuilder builder = new StreamsBuilder();
		LeaderboardTopology.define(builder, new RawSources(builder), new ProcessorProperties());
		Topology topology = builder.build();

		return topology.describe().subtopologies().stream()
				.flatMap(sub -> sub.nodes().stream())
				.filter(TopologyDescription.Source.class::isInstance)
				.map(TopologyDescription.Source.class::cast)
				.flatMap(source -> source.topicSet().stream())
				.collect(Collectors.toSet());
	}

	@Test
	void readsExactlyTheFiveInputs() {
		Set<String> external = sourceTopics().stream()
				.filter(topic -> !topic.contains("repartition"))
				.collect(Collectors.toSet());

		assertThat(external).containsExactlyInAnyOrder("position.raw", "drivers.raw",
				"intervals.raw", "laps.raw", "stints.raw");
	}

	@Test
	void neverReadsTelemetryOrSpoilers() {
		assertThat(sourceTopics()).noneMatch(topic ->
				topic.equals("car_data.raw") || topic.equals("location.raw")
						|| topic.equals("session_result.raw") || topic.equals("starting_grid.raw"));
	}

	@Test
	void storeKeepsAChangelog() {
		assertThat(LeaderboardTopology.driverStateStoreBuilder(new ProcessorProperties()).loggingEnabled()).isTrue();
	}
}
