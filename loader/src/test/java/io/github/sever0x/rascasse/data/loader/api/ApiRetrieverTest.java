package io.github.sever0x.rascasse.data.loader.api;

import io.github.sever0x.rascasse.data.storage.manifest.StreamType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.test.web.client.MockRestServiceServer;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestTemplate;
import tools.jackson.databind.JsonNode;

import java.time.OffsetDateTime;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.method;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.requestTo;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withStatus;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withSuccess;

/**
 * Pins how {@code ApiRetriever} reads an answer that carries no records. OpenF1 replies
 * {@code 404 "No results found"} instead of an empty array when a session has no data for an
 * endpoint - {@code intervals} in a practice session, for one - and the loader must read that as
 * "no data" and checkpoint the stream, not fail the session.
 *
 * <p>The stub server sits under the real {@link RestTemplate}, so the 404 travels the whole path:
 * the template raises {@code HttpClientErrorException.NotFound} and {@code ApiRetriever} catches it.
 */
class ApiRetrieverTest {

	private static final String INTERVALS_URL = "https://api.openf1.org/v1/intervals?session_key=9094";

	private RestTemplate restTemplate;

	private MockRestServiceServer server;

	private ApiRetriever retriever;

	@BeforeEach
	void bindStubServer() {
		restTemplate = new RestTemplate();
		server = MockRestServiceServer.bindTo(restTemplate).build();
		retriever = new ApiRetriever(new RateLimitedApiClient(restTemplate));
	}

	@Test
	void fetchMapsNotFoundToAnEmptyList() {
		server.expect(requestTo(INTERVALS_URL))
				.andExpect(method(HttpMethod.GET))
				.andRespond(withStatus(HttpStatus.NOT_FOUND)
						.contentType(MediaType.APPLICATION_JSON)
						.body("{\"detail\":\"No results found\"}"));

		assertThat(retriever.fetch(StreamType.INTERVALS, 9094L)).isEmpty();
		server.verify();
	}

	/** A 2xx with no body would otherwise reach the ingest loop as null and fail far from this call. */
	@Test
	void anEmptyBodyReadsAsNoRecords() {
		server.expect(requestTo(INTERVALS_URL))
				.andRespond(withStatus(HttpStatus.NO_CONTENT));

		assertThat(retriever.fetch(StreamType.INTERVALS, 9094L)).isEmpty();
		server.verify();
	}

	@Test
	void anArrayAnswerIsParsedIntoRecords() {
		server.expect(requestTo(INTERVALS_URL))
				.andRespond(withSuccess("""
						[
						  {"date":"2023-05-28T13:05:00.000000+00:00","session_key":9094,"meeting_key":1210,
						   "driver_number":1,"interval":0.5,"gap_to_leader":1.5}
						]
						""", MediaType.APPLICATION_JSON));

		List<JsonNode> intervals = retriever.fetch(StreamType.INTERVALS, 9094L);

		assertThat(intervals).hasSize(1);
		assertThat(intervals.getFirst().get("driver_number").intValue()).isEqualTo(1);
		assertThat(intervals.getFirst().get("date").asString()).isEqualTo("2023-05-28T13:05:00.000000+00:00");
		server.verify();
	}

	@Test
	void meetingsAndSessionsCarryTheConfiguredYear() {
		server.expect(requestTo("https://api.openf1.org/v1/meetings?year=2026"))
				.andRespond(withSuccess("[]", MediaType.APPLICATION_JSON));
		server.expect(requestTo("https://api.openf1.org/v1/sessions?year=2026&meeting_key=1308"))
				.andRespond(withSuccess("[]", MediaType.APPLICATION_JSON));

		assertThat(retriever.getMeetings(2026)).isEmpty();
		assertThat(retriever.getSessionsByMeeting(2026, 1308L)).isEmpty();
		server.verify();
	}

	@Test
	void fetchBuildsThePathFromTheStreamId() {
		server.expect(requestTo("https://api.openf1.org/v1/race_control?session_key=9094"))
				.andExpect(method(HttpMethod.GET))
				.andRespond(withSuccess("[]", MediaType.APPLICATION_JSON));

		assertThat(retriever.fetch(StreamType.RACE_CONTROL, 9094L)).isEmpty();
		server.verify();
	}

	@Test
	void fetchWindowAsksForTheHalfOpenSlice() {
		server.expect(request -> assertThat(request.getURI().getQuery())
						.isEqualTo("session_key=9094&date>=2023-05-28T13:00:00Z&date<2023-05-28T13:02:00Z"))
				.andExpect(request -> assertThat(request.getURI().getPath()).isEqualTo("/v1/car_data"))
				.andRespond(withSuccess("[]", MediaType.APPLICATION_JSON));

		OffsetDateTime from = OffsetDateTime.parse("2023-05-28T13:00:00Z");
		assertThat(retriever.fetchWindow(StreamType.CAR_DATA, 9094L, from, from.plusMinutes(2))).isEmpty();
		server.verify();
	}

	/** Any other client error still fails the session, so a real outage is not archived as "no data". */
	@Test
	void otherClientErrorsAreNotSwallowed() {
		server.expect(requestTo(INTERVALS_URL))
				.andRespond(withStatus(HttpStatus.BAD_REQUEST));

		assertThatThrownBy(() -> retriever.fetch(StreamType.INTERVALS, 9094L))
				.isInstanceOf(HttpClientErrorException.BadRequest.class);
		server.verify();
	}
}
