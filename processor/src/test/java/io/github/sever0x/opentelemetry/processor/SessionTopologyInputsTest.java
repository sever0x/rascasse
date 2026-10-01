package io.github.sever0x.opentelemetry.processor;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.Topics;
import io.github.sever0x.opentelemetry.processor.properties.ProcessorProperties;
import io.github.sever0x.opentelemetry.processor.topology.LeaderboardTopology;
import io.github.sever0x.opentelemetry.processor.topology.RawSources;
import io.github.sever0x.opentelemetry.processor.topology.ResultsProcessor;
import io.github.sever0x.opentelemetry.processor.topology.SessionProcessor;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.TopologyDescription;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

/**
 * What each part of the application topology reads, as {@code Topology.describe()} reports it. Which
 * sources end up in one subtopology decides how many tasks run a store: the session and the results
 * run on one partition, so nothing read on twenty may join them.
 */
class SessionTopologyInputsTest {

	private static final TopologyDescription DESCRIPTION = ProcessorDriver.topology().describe();

	@Test
	void readsRaceControlWeatherSessionLapsTheStandingsBeforeAndTheClock() {
		// broadcast.clock reaches lap-progress, which shares session-laps, and with it this subtopology.
		assertThat(externalSources(subtopologyWithStore(SessionProcessor.STORE_NAME)))
				.containsExactlyInAnyOrder("race_control.raw", "weather.raw", "championship_drivers_before.raw",
						"championship_teams_before.raw", Topics.BROADCAST_CLOCK);
		assertThat(sources(subtopologyWithStore(SessionProcessor.STORE_NAME)))
				.anyMatch(topic -> topic.endsWith("session-laps-repartition"));
	}

	@Test
	void resultsProcessorReadsOnlyAfterTimelineStreams() {
		Set<String> afterTimeline = Arrays.stream(StreamType.values())
				.filter(type -> type.release() == StreamType.Release.AFTER_TIMELINE)
				.map(StreamType::topic)
				.collect(Collectors.toSet());

		assertThat(sources(subtopologyWithStore(ResultsProcessor.STORE_NAME))).isEqualTo(afterTimeline);
		// And no other part of the topology reads them: the row and the session know nothing of the end.
		DESCRIPTION.subtopologies().stream()
				.filter(sub -> sub != subtopologyWithStore(ResultsProcessor.STORE_NAME))
				.forEach(sub -> assertThat(sources(sub)).doesNotContainAnyElementsOf(afterTimeline));
	}

	@Test
	void carDataAndLocationNeverReachAnyTopology() {
		Set<String> all = DESCRIPTION.subtopologies().stream()
				.flatMap(sub -> sources(sub).stream())
				.collect(Collectors.toSet());

		assertThat(all).doesNotContain(StreamType.CAR_DATA.topic(), StreamType.LOCATION.topic());
	}

	@Test
	void sessionStateSubTopologyDoesNotContainStintsTeamRadioOrOvertakesSources() {
		assertThat(sources(subtopologyWithStore(SessionProcessor.STORE_NAME)))
				.doesNotContain(StreamType.STINTS.topic(), StreamType.TEAM_RADIO.topic(), StreamType.OVERTAKES.topic(),
						StreamType.POSITION.topic(), StreamType.LAPS.topic());
	}

	@Test
	void everyInputTopicHasExactlyOneSourceNode() {
		assertThatCode(ProcessorDriver::topology).doesNotThrowAnyException();

		Map<String, Long> sourcesPerTopic = DESCRIPTION.subtopologies().stream()
				.flatMap(sub -> sub.nodes().stream())
				.filter(TopologyDescription.Source.class::isInstance)
				.map(TopologyDescription.Source.class::cast)
				.flatMap(source -> source.topicSet().stream())
				.collect(Collectors.groupingBy(Function.identity(), Collectors.counting()));

		assertThat(sourcesPerTopic).containsKeys("laps.raw", "stints.raw", "race_control.raw", "weather.raw",
				"position.raw", "intervals.raw", "drivers.raw", "overtakes.raw", "team_radio.raw", "session_result.raw",
				"starting_grid.raw", "championship_drivers.raw", "championship_teams.raw");
		assertThat(sourcesPerTopic.values()).containsOnly(1L);
	}

	@Test
	void theRowStillReadsItsFiveStreams() {
		assertThat(externalSources(subtopologyWithStore("driver-state")))
				.containsExactlyInAnyOrder("position.raw", "intervals.raw", "laps.raw", "stints.raw");
	}

	@Test
	void aTopologyThatDefinesOnlyTheRowReadsNothingElse() {
		// The sources are built on demand, so the row alone still reads its five streams and no more.
		StreamsBuilder builder = new StreamsBuilder();
		LeaderboardTopology.define(builder, new RawSources(builder), new ProcessorProperties());
		Set<String> topics = builder.build().describe().subtopologies().stream()
				.flatMap(sub -> externalSources(sub).stream())
				.collect(Collectors.toSet());

		assertThat(topics).containsExactlyInAnyOrder("position.raw", "intervals.raw", "laps.raw", "stints.raw", "drivers.raw");
	}

	private static TopologyDescription.Subtopology subtopologyWithStore(String store) {
		List<TopologyDescription.Subtopology> found = DESCRIPTION.subtopologies().stream()
				.filter(sub -> sub.nodes().stream()
						.filter(TopologyDescription.Processor.class::isInstance)
						.map(TopologyDescription.Processor.class::cast)
						.anyMatch(node -> node.stores().contains(store)))
				.toList();
		assertThat(found).as("subtopologies holding store %s", store).hasSize(1);
		return found.getFirst();
	}

	private static Set<String> sources(TopologyDescription.Subtopology subtopology) {
		return subtopology.nodes().stream()
				.filter(TopologyDescription.Source.class::isInstance)
				.map(TopologyDescription.Source.class::cast)
				.flatMap(source -> source.topicSet().stream())
				.collect(Collectors.toSet());
	}

	private static Set<String> externalSources(TopologyDescription.Subtopology subtopology) {
		return sources(subtopology).stream()
				.filter(topic -> !topic.contains("repartition"))
				.collect(Collectors.toSet());
	}
}
