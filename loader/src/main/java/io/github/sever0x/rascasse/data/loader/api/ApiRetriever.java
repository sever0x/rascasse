package io.github.sever0x.rascasse.data.loader.api;

import io.github.sever0x.rascasse.data.loader.api.model.Meeting;
import io.github.sever0x.rascasse.data.loader.api.model.Session;
import io.github.sever0x.rascasse.data.storage.manifest.StreamType;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpClientErrorException;
import tools.jackson.databind.JsonNode;

import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.util.List;

@Component
public class ApiRetriever {
	private static final String BASE_URL = "https://api.openf1.org/v1";

	/**
	 * OpenF1 has no offset/limit pagination; high-frequency endpoints (car_data, location)
	 * must instead be paged by slicing the session timeline into [from, to) windows
	 * using the {@code date>=} / {@code date<} comparison filters.
	 */
	private static final DateTimeFormatter DATE_FILTER = DateTimeFormatter.ISO_OFFSET_DATE_TIME;

	private static final String SESSION_KEY_PARAM = "session_key=";
	private static final String MEETING_KEY_PARAM = "meeting_key=";
	private static final String YEAR_PARAM = "year=2023";

	private final RateLimitedApiClient apiClient;

	public ApiRetriever(RateLimitedApiClient apiClient) {
		this.apiClient = apiClient;
	}

	public List<Meeting> getMeetings() {
		return get(BASE_URL + "/meetings?" + YEAR_PARAM, new ParameterizedTypeReference<>() {
		});
	}

	public List<Meeting> getMeetingByKey(Long meetingKey) {
		return get(BASE_URL + "/meetings?" + YEAR_PARAM + "&" + MEETING_KEY_PARAM + meetingKey, new ParameterizedTypeReference<>() {
		});
	}

	public List<Session> getSessionsByMeeting(Long meetingKey) {
		return get(BASE_URL + "/sessions?" + YEAR_PARAM + "&" + MEETING_KEY_PARAM + meetingKey, new ParameterizedTypeReference<>() {
		});
	}

	/**
	 * Fetches every record of one stream of a session, as the API sent it: no model in between, so a
	 * new field or a changed type reaches the archive unaltered.
	 */
	public List<JsonNode> fetch(StreamType type, long sessionKey) {
		return get(streamUrl(type, sessionKey), new ParameterizedTypeReference<>() {
		});
	}

	/**
	 * Fetches one [from, to) time slice of a high-frequency stream (~3.7 Hz) for every car in the session.
	 * Callers must page through the full session by repeatedly narrowing the window
	 * (e.g. minute by minute) - a single unbounded request would return millions of rows.
	 */
	public List<JsonNode> fetchWindow(StreamType type, long sessionKey, OffsetDateTime from, OffsetDateTime to) {
		return get(streamUrl(type, sessionKey) + dateWindow(from, to), new ParameterizedTypeReference<>() {
		});
	}

	private String streamUrl(StreamType type, long sessionKey) {
		return BASE_URL + "/" + type.id() + "?" + SESSION_KEY_PARAM + sessionKey;
	}

	private String dateWindow(OffsetDateTime from, OffsetDateTime to) {
		return "&date>=" + DATE_FILTER.format(from) + "&date<" + DATE_FILTER.format(to);
	}

	/**
	 * OpenF1 returns 404 "No results found" instead of an empty array when a session
	 * has no data for an endpoint (e.g. no {@code intervals} during practice sessions).
	 * Treat that as an empty result rather than letting the error propagate.
	 */
	private <T> List<T> get(String url, ParameterizedTypeReference<List<T>> responseType) {
		try {
			List<T> body = apiClient.get(url, responseType);
			// A body-less 2xx would otherwise reach the ingest loop as null and NPE there, far from
			// the call that produced it; read it as "no data", the same as the 404 below.
			return body != null ? body : List.of();
		} catch (HttpClientErrorException.NotFound e) {
			return List.of();
		}
	}
}
