package io.github.sever0x.opentelemetry.serving.web;

import io.github.sever0x.opentelemetry.event.EnrichedRow;
import io.github.sever0x.opentelemetry.event.FeedEvent;
import io.github.sever0x.opentelemetry.event.SessionResults;
import io.github.sever0x.opentelemetry.event.SessionState;
import io.github.sever0x.opentelemetry.event.TrackFlag;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** The response body's wire shape, against a literal JSON string, field names included. */
class LeaderboardResponseJsonTest {

	private final ObjectMapper mapper = JsonMapper.builder().findAndAddModules().build();

	@Test
	void writesTheContractShapeForAFullRowAndARosterOnlyRow() {
		Instant run = Instant.parse("2026-09-06T09:00:00Z");
		Instant eventTime = Instant.parse("2023-05-28T13:00:05.500Z");
		EnrichedRow full = new EnrichedRow(9094, 44, run, 3, eventTime,
				"HAM", "Lewis Hamilton", "Mercedes", "#27F4D2", 2, 1, "+3.201", 12, "1:24.594", "MEDIUM", 8,
				null, null, null, null, null, null, null, null, null, null, null, null);
		EnrichedRow rosterOnly = new EnrichedRow(9094, 1, run, 1, run,
				"VER", "Max Verstappen", "Red Bull Racing", "#3671C6", null, null, null, null, null, null, null,
				null, null, null, null, null, null, null, null, null, null, null, null);
		LeaderboardResponse response = new LeaderboardResponse(BroadcastStatus.LIVE, List.of(full, rosterOnly), null, List.of(), null);

		String json = mapper.writeValueAsString(response);

		String expected = """
				{"status":"live","rows":[
				{"sessionKey":9094,"driverNumber":44,"runId":"2026-09-06T09:00:00Z","version":3,
				 "eventTime":"2023-05-28T13:00:05.500Z","code":"HAM","fullName":"Lewis Hamilton",
				 "teamName":"Mercedes","teamColour":"#27F4D2","position":2,"positionDelta":1,
				 "gapToLeader":"+3.201","lapNumber":12,"lastLap":"1:24.594","tyre":"MEDIUM","tyreAge":8,
				 "interval":null,"sector1":null,"sector2":null,"sector3":null,
				 "segments1":null,"segments2":null,"segments3":null,
				 "i1Speed":null,"i2Speed":null,"stSpeed":null,"pitStops":null,"pitOutLap":null},
				{"sessionKey":9094,"driverNumber":1,"runId":"2026-09-06T09:00:00Z","version":1,
				 "eventTime":"2026-09-06T09:00:00Z","code":"VER","fullName":"Max Verstappen",
				 "teamName":"Red Bull Racing","teamColour":"#3671C6","position":null,"positionDelta":null,
				 "gapToLeader":null,"lapNumber":null,"lastLap":null,"tyre":null,"tyreAge":null,
				 "interval":null,"sector1":null,"sector2":null,"sector3":null,
				 "segments1":null,"segments2":null,"segments3":null,
				 "i1Speed":null,"i2Speed":null,"stSpeed":null,"pitStops":null,"pitOutLap":null}
				],"session":null,"feed":[],"results":null}""";

		assertThat(mapper.readTree(json)).isEqualTo(mapper.readTree(expected));
	}

	@Test
	void bodyCarriesSessionFeedAndResults() {
		Instant run = Instant.parse("2026-09-06T09:00:00Z");
		SessionState state = StreamTestSupport.state(9094, run, 4, TrackFlag.YELLOW);
		FeedEvent event = StreamTestSupport.feedEvent(9094, run, "3f2a", Instant.parse("2023-05-28T13:10:00Z"));
		SessionResults results = StreamTestSupport.results(9094, run, 1);
		LeaderboardResponse response = new LeaderboardResponse(BroadcastStatus.FINISHED, List.of(), state, List.of(event),
				results);

		JsonNode json = mapper.readTree(mapper.writeValueAsString(response));

		assertThat(json.propertyNames()).containsExactly("status", "rows", "session", "feed", "results");
		assertThat(json.get("session").get("version").asLong()).isEqualTo(4);
		assertThat(json.get("session").get("trackFlag").asString()).isEqualTo("YELLOW");
		assertThat(json.get("feed").get(0).get("id").asString()).isEqualTo("3f2a");
		assertThat(json.get("feed").get(0).get("kind").asString()).isEqualTo("BLUE_FLAG");
		assertThat(json.get("results").get("classification").get(0).get("points").asDouble()).isEqualTo(25.0);
	}
}
