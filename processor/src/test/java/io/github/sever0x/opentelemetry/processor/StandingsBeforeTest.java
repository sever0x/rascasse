package io.github.sever0x.opentelemetry.processor;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.RawEvent;
import io.github.sever0x.opentelemetry.event.SessionState;
import io.github.sever0x.opentelemetry.event.StandingsBefore;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The standings before the session: the loader derives them from the archived standings, replay sends
 * them before the timeline, and the session state carries them. The results branch does not read them.
 * The records here are cut from the 9094 standings the way the loader's derive step cuts them.
 */
class StandingsBeforeTest {

	private static final JsonMapper MAPPER = JsonMapper.builder().build();
	private static final Instant RUN = Instant.parse("2026-09-30T10:00:00Z");
	private static final Instant RACE_START = Instant.parse("2023-05-28T13:00:00Z");

	@Test
	void standingsBeforeIsSetOnceFromTheDerivedStream() {
		try (ProcessorDriver driver = new ProcessorDriver()) {
			List<RawEvent> before = before();
			driver.pipeAll(before);
			List<SessionState> states = driver.stateValues();

			assertThat(states).hasSize(before.size());
			SessionState first = states.getLast();
			StandingsBefore standings = first.standingsBefore();
			assertThat(standings).isNotNull();
			assertThat(standings.drivers()).hasSize(20);
			assertThat(standings.drivers().getFirst()).isEqualTo(new StandingsBefore.Driver(1, 1, 119.0));
			assertThat(standings.drivers()).extracting(StandingsBefore.Driver::position).isSorted();
			assertThat(standings.teams()).hasSize(10);
			assertThat(standings.teams().getFirst()).isEqualTo(new StandingsBefore.Team("Red Bull Racing", 1, 224.0));

			// A second copy of a record, or one that names a held driver with other values, changes nothing.
			driver.pipe(before.getFirst());
			driver.pipe(derived(StreamType.CHAMPIONSHIP_DRIVERS_BEFORE, "driver_number", MAPPER.getNodeFactory().numberNode(1), 1, 144.0));
			assertThat(driver.stateValues()).extracting(SessionState::version).containsOnly(first.version());

			// The race that follows leaves them as they were.
			driver.pipeAll(FixtureRace.events(9094, RUN, RACE_START, EnumSet.of(StreamType.RACE_CONTROL, StreamType.WEATHER)));
			assertThat(driver.stateValues().getLast().standingsBefore()).isEqualTo(standings);
		}
	}

	@Test
	void aNewRunTakesTheStandingsAfresh() {
		try (ProcessorDriver driver = new ProcessorDriver()) {
			driver.pipeAll(before());
			RawEvent leader = before().getFirst();
			driver.pipe(new RawEvent(9094, RUN.plusSeconds(60), null, leader.type(), leader.eventTime(), leader.payload(), null, null));

			List<SessionState> states = driver.stateValues();
			assertThat(states).isNotEmpty();
			StandingsBefore standings = states.getLast().standingsBefore();
			assertThat(standings).isNotNull();
			assertThat(standings.drivers()).containsExactly(new StandingsBefore.Driver(1, 1, 119.0));
			assertThat(standings.teams()).isEmpty();
		}
	}

	@Test
	void resultsProcessorNeverReadsTheDerivedStream() {
		try (ProcessorDriver driver = new ProcessorDriver()) {
			driver.pipeAll(before());

			assertThat(driver.results()).isEmpty();
		}
	}

	@Test
	void aSessionWithoutTheDerivedStreamHasNoStandingsBefore() {
		try (ProcessorDriver driver = new ProcessorDriver()) {
			driver.pipeAll(FixtureRace.events(9094, RUN, RACE_START, EnumSet.of(StreamType.RACE_CONTROL, StreamType.WEATHER)));

			assertThat(driver.stateValues()).isNotEmpty().allSatisfy(state -> assertThat(state.standingsBefore()).isNull());
		}
	}

	/** The two derived streams of 9094, drivers first, as replay sends them before the timeline. */
	private static List<RawEvent> before() {
		List<RawEvent> events = new ArrayList<>();
		for (JsonNode record : FixtureRace.read(9094, StreamType.CHAMPIONSHIP_DRIVERS.id())) {
			events.add(derived(StreamType.CHAMPIONSHIP_DRIVERS_BEFORE, "driver_number", record.get("driver_number"),
					record.get("position_start").asInt(), record.get("points_start").asDouble()));
		}
		for (JsonNode record : FixtureRace.read(9094, StreamType.CHAMPIONSHIP_TEAMS.id())) {
			events.add(derived(StreamType.CHAMPIONSHIP_TEAMS_BEFORE, "team_name", record.get("team_name"),
					record.get("position_start").asInt(), record.get("points_start").asDouble()));
		}
		return events;
	}

	private static RawEvent derived(StreamType type, String nameField, JsonNode name, int position, double points) {
		ObjectNode payload = MAPPER.createObjectNode();
		payload.set(nameField, name);
		payload.put("position_start", position);
		payload.put("points_start", points);
		return RawEvent.of(9094, RUN, type, RACE_START, payload);
	}
}
