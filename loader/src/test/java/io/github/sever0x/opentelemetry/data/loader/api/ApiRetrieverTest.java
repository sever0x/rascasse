package io.github.sever0x.opentelemetry.data.loader.api;

import io.github.sever0x.opentelemetry.data.loader.api.model.Interval;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.test.web.client.MockRestServiceServer;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestTemplate;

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
	void aNotFoundAnswerReadsAsNoRecords() {
		server.expect(requestTo(INTERVALS_URL))
				.andExpect(method(HttpMethod.GET))
				.andRespond(withStatus(HttpStatus.NOT_FOUND)
						.contentType(MediaType.APPLICATION_JSON)
						.body("{\"detail\":\"No results found\"}"));

		assertThat(retriever.getIntervalHistoryBySession(9094L)).isEmpty();
		server.verify();
	}

	/** A 2xx with no body would otherwise reach the ingest loop as null and fail far from this call. */
	@Test
	void anEmptyBodyReadsAsNoRecords() {
		server.expect(requestTo(INTERVALS_URL))
				.andRespond(withStatus(HttpStatus.NO_CONTENT));

		assertThat(retriever.getIntervalHistoryBySession(9094L)).isEmpty();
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

		List<Interval> intervals = retriever.getIntervalHistoryBySession(9094L);

		assertThat(intervals).hasSize(1);
		assertThat(intervals.getFirst().driverNumber()).isEqualTo(1);
		assertThat(intervals.getFirst().date()).isEqualTo("2023-05-28T13:05:00.000000+00:00");
		server.verify();
	}

	/** Any other client error still fails the session, so a real outage is not archived as "no data". */
	@Test
	void otherClientErrorsAreNotSwallowed() {
		server.expect(requestTo(INTERVALS_URL))
				.andRespond(withStatus(HttpStatus.BAD_REQUEST));

		assertThatThrownBy(() -> retriever.getIntervalHistoryBySession(9094L))
				.isInstanceOf(HttpClientErrorException.BadRequest.class);
		server.verify();
	}
}
