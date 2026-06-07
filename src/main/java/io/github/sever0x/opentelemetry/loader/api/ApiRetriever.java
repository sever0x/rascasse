package io.github.sever0x.opentelemetry.loader.api;

import io.github.sever0x.opentelemetry.loader.api.model.Meeting;
import io.github.sever0x.opentelemetry.loader.api.model.Session;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.stereotype.Component;

import java.util.List;

@Component
public class ApiRetriever {
	private static final String BASE_URL = "https://api.openf1.org/v1";

	private static final String QUERY = "?year=2023";

	private final RateLimitedApiClient apiClient;

	public ApiRetriever(RateLimitedApiClient apiClient) {
		this.apiClient = apiClient;
	}

	public List<Meeting> getMeetings() {
		return apiClient.get(BASE_URL + "/meetings" + QUERY, new ParameterizedTypeReference<>() {});
	}

	public List<Session> getSessionsByMeeting(Long meetingKey) {
		return apiClient.get(BASE_URL + "/sessions" + QUERY + "&meeting_key=" + meetingKey, new ParameterizedTypeReference<>() {});
	}
}
