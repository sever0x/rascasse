package io.github.sever0x.opentelemetry.event;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;

import static io.github.sever0x.opentelemetry.event.ContractJson.MAPPER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The wire shape of {@code session.feed} and the id that lets a repeated delivery collapse into one event. */
class FeedEventSerdeTest {

	private static final Instant RUN_ID = Instant.parse("2026-09-11T10:00:00.123Z");

	private static final Instant BLUE_FLAG_TIME = Instant.parse("2023-05-28T13:28:38Z");

	/** A race control record of the 2023 Monaco race, byte for byte as the archive holds it. */
	private static final String BLUE_FLAG_PAYLOAD = """
			{"meeting_key":1210,"session_key":9094,"date":"2023-05-28T13:28:38+00:00","driver_number":23,\
			"lap_number":20,"category":"Flag","flag":"BLUE","scope":"Driver","sector":null,\
			"qualifying_phase":null,"message":"WAVED BLUE FLAG FOR CAR 23 (ALB) TIMED AT 15:28:38"}""";

	private static final Instant PIT_STOP_TIME = Instant.parse("2023-05-28T14:15:42.427Z");

	/** Driver 1's second stint in the same race; its moment is the start of the out-lap, lap 56. */
	private static final String PIT_STOP_PAYLOAD = """
			{"meeting_key":1210,"session_key":9094,"stint_number":2,"driver_number":1,"lap_start":55,\
			"lap_end":78,"compound":"INTERMEDIATE","tyre_age_at_start":0}""";

	@Test
	void roundTripsABlueFlagEvent() {
		FeedEvent event = new FeedEvent(9094, RUN_ID, FeedEvent.idOf("race_control", BLUE_FLAG_TIME, BLUE_FLAG_PAYLOAD),
				BLUE_FLAG_TIME, FeedKind.BLUE_FLAG, 20, List.of(23),
				"WAVED BLUE FLAG FOR CAR 23 (ALB) TIMED AT 15:28:38", "BLUE", null, null, null, null, null);

		assertThat(MAPPER.readValue(MAPPER.writeValueAsString(event), FeedEvent.class)).isEqualTo(event);
		ContractJson.assertMatchesGolden(event, "feed-event-blue-flag.json");
	}

	@Test
	void roundTripsAPitStopEvent() {
		FeedEvent event = new FeedEvent(9094, RUN_ID, FeedEvent.idOf("stints", PIT_STOP_TIME, PIT_STOP_PAYLOAD),
				PIT_STOP_TIME, FeedKind.PIT_STOP, 55, List.of(1),
				null, null, null, null, null, "INTERMEDIATE", 0);

		assertThat(MAPPER.readValue(MAPPER.writeValueAsString(event), FeedEvent.class)).isEqualTo(event);
		ContractJson.assertMatchesGolden(event, "feed-event-pit-stop.json");
	}

	@Test
	void idIsStableForTheSameInput() {
		String first = FeedEvent.idOf("race_control", BLUE_FLAG_TIME, BLUE_FLAG_PAYLOAD);
		String second = FeedEvent.idOf("race_control", Instant.parse("2023-05-28T13:28:38Z"),
				new String(BLUE_FLAG_PAYLOAD.toCharArray()));

		assertThat(first).isEqualTo(second);
		// The first 16 hex digits of SHA-256 over "race_control\n2023-05-28T13:28:38Z\n" + payload,
		// computed outside Java (Python hashlib).
		assertThat(first).isEqualTo("98df25f2628d5117");
	}

	@Test
	void idChangesWithEachPartOfTheInput() {
		String id = FeedEvent.idOf("race_control", BLUE_FLAG_TIME, BLUE_FLAG_PAYLOAD);

		assertThat(FeedEvent.idOf("team_radio", BLUE_FLAG_TIME, BLUE_FLAG_PAYLOAD)).isNotEqualTo(id);
		assertThat(FeedEvent.idOf("race_control", BLUE_FLAG_TIME.plusMillis(1), BLUE_FLAG_PAYLOAD)).isNotEqualTo(id);
		assertThat(FeedEvent.idOf("race_control", BLUE_FLAG_TIME, BLUE_FLAG_PAYLOAD.replace("23", "24")))
				.isNotEqualTo(id);
	}

	@Test
	void constructorRejectsANullRunIdOrEventTime() {
		assertThatThrownBy(() -> new FeedEvent(9094, null, "98df25f2628d5117", BLUE_FLAG_TIME, FeedKind.OTHER,
				null, List.of(), null, null, null, null, null, null, null))
				.isInstanceOf(NullPointerException.class)
				.hasMessageContaining("runId");

		assertThatThrownBy(() -> new FeedEvent(9094, RUN_ID, "98df25f2628d5117", null, FeedKind.OTHER,
				null, List.of(), null, null, null, null, null, null, null))
				.isInstanceOf(NullPointerException.class)
				.hasMessageContaining("eventTime");
	}
}
