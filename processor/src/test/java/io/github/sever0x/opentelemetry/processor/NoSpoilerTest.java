package io.github.sever0x.opentelemetry.processor;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.EnrichedRow;
import io.github.sever0x.opentelemetry.processor.properties.ProcessorProperties;
import io.github.sever0x.opentelemetry.processor.topology.LeaderboardTopology;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.TopologyDescription;
import org.junit.jupiter.api.Test;

import java.lang.reflect.RecordComponent;
import java.util.Arrays;
import java.util.Set;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Three streams of the archive know the end of the race before it is driven: {@code session_result}
 * and {@code starting_grid} go out as a snapshot at second zero, and a {@code stints} record carries
 * the lap its driver will pit on. None of them may reach the leaderboard.
 */
class NoSpoilerTest {

	@Test
	void theTopologyReadsNoStreamThatKnowsTheResult() {
		StreamsBuilder builder = new StreamsBuilder();
		LeaderboardTopology.define(builder, new ProcessorProperties());

		Set<String> sources = builder.build().describe().subtopologies().stream()
				.flatMap(subtopology -> subtopology.nodes().stream())
				.filter(TopologyDescription.Source.class::isInstance)
				.map(TopologyDescription.Source.class::cast)
				.flatMap(source -> source.topicSet().stream())
				.collect(Collectors.toSet());

		assertThat(sources)
				.doesNotContain(StreamType.SESSION_RESULT.topic())
				.doesNotContain(StreamType.STARTING_GRID.topic())
				.doesNotContain(StreamType.CHAMPIONSHIP_DRIVERS.topic());
	}

	@Test
	void theEnrichedRowHasNoFieldForAPitLapOrAFinishingPosition() {
		// The contract itself is the guard: a field that does not exist cannot be filled from
		// stints.lap_end or from session_result.
		Set<String> fields = Arrays.stream(EnrichedRow.class.getRecordComponents())
				.map(RecordComponent::getName)
				.collect(Collectors.toSet());

		assertThat(fields)
				.doesNotContain("lapEnd")
				.doesNotContain("dnf")
				.doesNotContain("points")
				.doesNotContain("finishingPosition");
	}

	@Test
	void enrichedRowHasNoBestLapField() {
		// A best lap depends on laps that race control deletes, and the row's branch never reads race
		// control. It comes from the session state; a field here would be a second, wrong source.
		Set<String> fields = Arrays.stream(EnrichedRow.class.getRecordComponents())
				.map(RecordComponent::getName)
				.collect(Collectors.toSet());

		assertThat(fields).doesNotContain("bestLap");
	}
}
