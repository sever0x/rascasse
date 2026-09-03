package io.github.sever0x.opentelemetry.data.loader.api;

import io.github.sever0x.opentelemetry.data.loader.api.model.CarData;
import io.github.sever0x.opentelemetry.data.loader.api.model.ChampionshipDriverStanding;
import io.github.sever0x.opentelemetry.data.loader.api.model.ChampionshipTeamStanding;
import io.github.sever0x.opentelemetry.data.loader.api.model.Driver;
import io.github.sever0x.opentelemetry.data.loader.api.model.Interval;
import io.github.sever0x.opentelemetry.data.loader.api.model.Lap;
import io.github.sever0x.opentelemetry.data.loader.api.model.Location;
import io.github.sever0x.opentelemetry.data.loader.api.model.Meeting;
import io.github.sever0x.opentelemetry.data.loader.api.model.Overtake;
import io.github.sever0x.opentelemetry.data.loader.api.model.Pit;
import io.github.sever0x.opentelemetry.data.loader.api.model.Position;
import io.github.sever0x.opentelemetry.data.loader.api.model.RaceControlMessage;
import io.github.sever0x.opentelemetry.data.loader.api.model.Session;
import io.github.sever0x.opentelemetry.data.loader.api.model.SessionResult;
import io.github.sever0x.opentelemetry.data.loader.api.model.StartingGridPosition;
import io.github.sever0x.opentelemetry.data.loader.api.model.Stint;
import io.github.sever0x.opentelemetry.data.loader.api.model.TeamRadioMessage;
import io.github.sever0x.opentelemetry.data.loader.api.model.Weather;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpClientErrorException;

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

	public List<Driver> getDriversBySession(Long sessionKey) {
		return get(BASE_URL + "/drivers?" + SESSION_KEY_PARAM + sessionKey, new ParameterizedTypeReference<>() {
		});
	}

	public List<Weather> getWeatherBySession(Long sessionKey) {
		return get(BASE_URL + "/weather?" + SESSION_KEY_PARAM + sessionKey, new ParameterizedTypeReference<>() {
		});
	}

	public List<Stint> getStintsBySession(Long sessionKey) {
		return get(BASE_URL + "/stints?" + SESSION_KEY_PARAM + sessionKey, new ParameterizedTypeReference<>() {
		});
	}

	public List<RaceControlMessage> getRaceControlMessagesBySession(Long sessionKey) {
		return get(BASE_URL + "/race_control?" + SESSION_KEY_PARAM + sessionKey, new ParameterizedTypeReference<>() {
		});
	}

	public List<Position> getPositionHistoryBySession(Long sessionKey) {
		return get(BASE_URL + "/position?" + SESSION_KEY_PARAM + sessionKey, new ParameterizedTypeReference<>() {
		});
	}

	public List<Interval> getIntervalHistoryBySession(Long sessionKey) {
		return get(BASE_URL + "/intervals?" + SESSION_KEY_PARAM + sessionKey, new ParameterizedTypeReference<>() {
		});
	}

	public List<Lap> getLapsBySession(Long sessionKey) {
		return get(BASE_URL + "/laps?" + SESSION_KEY_PARAM + sessionKey, new ParameterizedTypeReference<>() {
		});
	}

	public List<Pit> getPitStopsBySession(Long sessionKey) {
		return get(BASE_URL + "/pit?" + SESSION_KEY_PARAM + sessionKey, new ParameterizedTypeReference<>() {
		});
	}

	public List<StartingGridPosition> getStartingGridBySession(Long sessionKey) {
		return get(BASE_URL + "/starting_grid?" + SESSION_KEY_PARAM + sessionKey, new ParameterizedTypeReference<>() {
		});
	}

	public List<SessionResult> getSessionResultBySession(Long sessionKey) {
		return get(BASE_URL + "/session_result?" + SESSION_KEY_PARAM + sessionKey, new ParameterizedTypeReference<>() {
		});
	}

	public List<TeamRadioMessage> getTeamRadioMessagesBySession(Long sessionKey) {
		return get(BASE_URL + "/team_radio?" + SESSION_KEY_PARAM + sessionKey, new ParameterizedTypeReference<>() {
		});
	}

	public List<Overtake> getOvertakesBySession(Long sessionKey) {
		return get(BASE_URL + "/overtakes?" + SESSION_KEY_PARAM + sessionKey, new ParameterizedTypeReference<>() {
		});
	}

	public List<ChampionshipDriverStanding> getChampionshipDriverStandingsBySession(Long sessionKey) {
		return get(BASE_URL + "/championship_drivers?" + SESSION_KEY_PARAM + sessionKey, new ParameterizedTypeReference<>() {
		});
	}

	public List<ChampionshipTeamStanding> getChampionshipTeamStandingsBySession(Long sessionKey) {
		return get(BASE_URL + "/championship_teams?" + SESSION_KEY_PARAM + sessionKey, new ParameterizedTypeReference<>() {
		});
	}

	/**
	 * Fetches one [from, to) time slice of car telemetry (~3.7 Hz) for every car in the session.
	 * Callers must page through the full session by repeatedly narrowing the window
	 * (e.g. minute by minute) - a single unbounded request would return millions of rows.
	 */
	public List<CarData> getCarDataBySessionWindow(Long sessionKey, OffsetDateTime from, OffsetDateTime to) {
		return get(BASE_URL + "/car_data?" + SESSION_KEY_PARAM + sessionKey + dateWindow(from, to), new ParameterizedTypeReference<>() {
		});
	}

	/**
	 * Fetches one [from, to) time slice of car location data (~3.7 Hz) for every car in the session.
	 * See {@link #getCarDataBySessionWindow} for why this is windowed rather than a single bulk call.
	 */
	public List<Location> getLocationBySessionWindow(Long sessionKey, OffsetDateTime from, OffsetDateTime to) {
		return get(BASE_URL + "/location?" + SESSION_KEY_PARAM + sessionKey + dateWindow(from, to), new ParameterizedTypeReference<>() {
		});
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
