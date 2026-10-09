package io.github.sever0x.opentelemetry.processor;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.EnrichedRow;
import io.github.sever0x.opentelemetry.event.FeedEvent;
import io.github.sever0x.opentelemetry.processor.properties.ProcessorProperties;
import io.github.sever0x.opentelemetry.processor.topology.FeedMapper;
import io.github.sever0x.opentelemetry.processor.topology.LeaderboardTopology;
import io.github.sever0x.opentelemetry.processor.topology.RawSources;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.TopologyDescription;
import org.junit.jupiter.api.Test;

import java.lang.reflect.RecordComponent;
import java.time.Instant;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.Set;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Some streams of the archive know the end of the race before it is driven: {@code session_result},
 * {@code starting_grid} and the championship standings, and a {@code stints} record carries the lap
 * its driver will pit on. Replay sends the first group only after the timeline, and only the results
 * branch reads it; the lap a driver pits on reaches nothing at all.
 */
class NoSpoilerTest {

	private static final Instant RUN = Instant.parse("2026-09-30T10:00:00Z");
	private static final Instant SESSION_START = Instant.parse("2023-05-28T13:00:00Z");

	@Test
	void theTopologyReadsNoStreamThatKnowsTheResult() {
		StreamsBuilder builder = new StreamsBuilder();
		LeaderboardTopology.define(builder, new RawSources(builder), new ProcessorProperties());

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

	@Test
	void sessionBranchNeverForwardsResultsWithoutAnAfterTimelineRecord() {
		try (ProcessorDriver driver = new ProcessorDriver()) {
			driver.pipeAll(FixtureRace.events(9094, RUN, SESSION_START, EnumSet.of(StreamType.DRIVERS, StreamType.POSITION,
					StreamType.INTERVALS, StreamType.LAPS, StreamType.STINTS, StreamType.RACE_CONTROL, StreamType.WEATHER,
					StreamType.OVERTAKES, StreamType.TEAM_RADIO)));

			assertThat(driver.stateValues()).isNotEmpty();
			assertThat(driver.feed()).isNotEmpty();
			assertThat(driver.results()).isEmpty();
		}
	}

	@Test
	void pitStopDerivationNeverReadsLapEnd() {
		Instant at = Instant.parse("2023-05-28T14:15:42.427Z");
		FeedEvent pitsOnLapSeventyEight = FeedMapper.map(RawEvents.stints(9094, RUN, 1, at, 2, 55, 78, "INTERMEDIATE", 0));
		FeedEvent pitsOnLapSixty = FeedMapper.map(RawEvents.stints(9094, RUN, 1, at, 2, 55, 60, "INTERMEDIATE", 0));

		assertThat(pitsOnLapSixty).isNotNull();
		// The id is a hash of the whole raw record, so it differs; every field a viewer reads is the same.
		assertThat(pitsOnLapSixty).usingRecursiveComparison().ignoringFields("id").isEqualTo(pitsOnLapSeventyEight);
		assertThat(pitsOnLapSixty.lapNumber()).isEqualTo(55);
		Set<String> fields = Arrays.stream(FeedEvent.class.getRecordComponents())
				.map(RecordComponent::getName)
				.collect(Collectors.toSet());
		assertThat(fields).doesNotContain("lapEnd");
	}
}
