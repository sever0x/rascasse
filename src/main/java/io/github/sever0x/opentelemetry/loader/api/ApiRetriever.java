package io.github.sever0x.opentelemetry.loader.api;

import io.github.sever0x.opentelemetry.loader.api.model.Meeting;
import io.github.sever0x.opentelemetry.loader.api.model.Session;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpMethod;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestTemplate;

import java.util.List;

@Component
public class ApiRetriever {
	private static String BASE_URL = "https://api.openf1.org/v1";

	private static String QUERY = "?year=2023";

	private final RestTemplate restTemplate = new RestTemplate();

	public List<Meeting> getMeetings() {
		ResponseEntity<List<Meeting>> meetings = restTemplate.exchange(BASE_URL + "/meetings" + QUERY,
				HttpMethod.GET, null, new ParameterizedTypeReference<>() {});
		return meetings.getBody();
	}

	public List<Session> getSessionsByMeeting(Long meetingKey) {
		ResponseEntity<List<Session>> sessions = restTemplate.exchange(BASE_URL + "/sessions" + QUERY + "&meeting_key=" + meetingKey,
				HttpMethod.GET, null, new ParameterizedTypeReference<>() {});
		return sessions.getBody();
	}
}
