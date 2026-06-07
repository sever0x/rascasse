package io.github.sever0x.opentelemetry.loader.api;

import io.github.sever0x.opentelemetry.loader.api.model.ChampionshipDriverStanding;
import io.github.sever0x.opentelemetry.loader.api.model.ChampionshipTeamStanding;
import io.github.sever0x.opentelemetry.loader.api.model.Driver;
import io.github.sever0x.opentelemetry.loader.api.model.Interval;
import io.github.sever0x.opentelemetry.loader.api.model.Lap;
import io.github.sever0x.opentelemetry.loader.api.model.Meeting;
import io.github.sever0x.opentelemetry.loader.api.model.Overtake;
import io.github.sever0x.opentelemetry.loader.api.model.Pit;
import io.github.sever0x.opentelemetry.loader.api.model.Position;
import io.github.sever0x.opentelemetry.loader.api.model.RaceControlMessage;
import io.github.sever0x.opentelemetry.loader.api.model.Session;
import io.github.sever0x.opentelemetry.loader.api.model.SessionResult;
import io.github.sever0x.opentelemetry.loader.api.model.StartingGridPosition;
import io.github.sever0x.opentelemetry.loader.api.model.Stint;
import io.github.sever0x.opentelemetry.loader.api.model.TeamRadioMessage;
import io.github.sever0x.opentelemetry.loader.api.model.Weather;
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
		return apiClient.get(BASE_URL + "/meetings" + QUERY, new ParameterizedTypeReference<>() {
		});
	}

	public List<Session> getSessionsByMeeting(Long meetingKey) {
		return apiClient.get(BASE_URL + "/sessions" + QUERY + "&meeting_key=" + meetingKey, new ParameterizedTypeReference<>() {
		});
	}

	public List<Driver> getDriversBySession(Long sessionKey) {
		return apiClient.get(BASE_URL + "/drivers" + QUERY + "&session_key=" + sessionKey, new ParameterizedTypeReference<>() {
		});
	}

	public List<Weather> getWeatherBySession(Long sessionKey) {
		return apiClient.get(BASE_URL + "/weather" + QUERY + "&session_key=" + sessionKey, new ParameterizedTypeReference<>() {
		});
	}

	public List<Stint> getStintsBySession(Long sessionKey) {
		return apiClient.get(BASE_URL + "/stints" + QUERY + "&session_key=" + sessionKey, new ParameterizedTypeReference<>() {
		});
	}

	public List<RaceControlMessage> getRaceControlMessagesBySession(Long sessionKey) {
		return apiClient.get(BASE_URL + "/race_control" + QUERY + "&session_key=" + sessionKey, new ParameterizedTypeReference<>() {
		});
	}

	public List<Position> getPositionHistoryBySession(Long sessionKey) {
		return apiClient.get(BASE_URL + "/position" + QUERY + "&session_key=" + sessionKey, new ParameterizedTypeReference<>() {
		});
	}

	public List<Interval> getIntervalHistoryBySession(Long sessionKey) {
		return apiClient.get(BASE_URL + "/intervals" + QUERY + "&session_key=" + sessionKey, new ParameterizedTypeReference<>() {
		});
	}

	public List<Lap> getLapsBySession(Long sessionKey) {
		return apiClient.get(BASE_URL + "/laps" + QUERY + "&session_key=" + sessionKey, new ParameterizedTypeReference<>() {
		});
	}

	public List<Pit> getPitStopsBySession(Long sessionKey) {
		return apiClient.get(BASE_URL + "/pit" + QUERY + "&session_key=" + sessionKey, new ParameterizedTypeReference<>() {
		});
	}

	public List<StartingGridPosition> getStartingGridBySession(Long sessionKey) {
		return apiClient.get(BASE_URL + "/starting_grid" + QUERY + "&session_key=" + sessionKey, new ParameterizedTypeReference<>() {
		});
	}

	public List<SessionResult> getSessionResultBySession(Long sessionKey) {
		return apiClient.get(BASE_URL + "/session_result" + QUERY + "&session_key=" + sessionKey, new ParameterizedTypeReference<>() {
		});
	}

	public List<TeamRadioMessage> getTeamRadioMessagesBySession(Long sessionKey) {
		return apiClient.get(BASE_URL + "/team_radio" + QUERY + "&session_key=" + sessionKey, new ParameterizedTypeReference<>() {
		});
	}

	public List<Overtake> getOvertakesBySession(Long sessionKey) {
		return apiClient.get(BASE_URL + "/overtakes" + QUERY + "&session_key=" + sessionKey, new ParameterizedTypeReference<>() {
		});
	}

	public List<ChampionshipDriverStanding> getChampionshipDriverStandingsBySession(Long sessionKey) {
		return apiClient.get(BASE_URL + "/championship_drivers" + QUERY + "&session_key=" + sessionKey, new ParameterizedTypeReference<>() {
		});
	}

	public List<ChampionshipTeamStanding> getChampionshipTeamStandingsBySession(Long sessionKey) {
		return apiClient.get(BASE_URL + "/championship_teams" + QUERY + "&session_key=" + sessionKey, new ParameterizedTypeReference<>() {
		});
	}
}
