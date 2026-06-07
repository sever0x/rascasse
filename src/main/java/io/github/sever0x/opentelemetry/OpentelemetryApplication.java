package io.github.sever0x.opentelemetry;

import io.github.sever0x.opentelemetry.loader.api.ApiRetriever;
import io.github.sever0x.opentelemetry.loader.api.model.ChampionshipDriverStanding;
import io.github.sever0x.opentelemetry.loader.api.model.ChampionshipTeamStanding;
import io.github.sever0x.opentelemetry.loader.api.model.Driver;
import io.github.sever0x.opentelemetry.loader.api.model.Overtake;
import io.github.sever0x.opentelemetry.loader.api.model.Pit;
import io.github.sever0x.opentelemetry.loader.api.model.SessionResult;
import io.github.sever0x.opentelemetry.loader.api.model.StartingGridPosition;
import io.github.sever0x.opentelemetry.loader.api.model.TeamRadioMessage;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.web.client.HttpClientErrorException;

import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import java.util.stream.Collectors;

@SpringBootApplication
public class OpentelemetryApplication implements CommandLineRunner {

	private static final DateTimeFormatter TIME_OF_DAY = DateTimeFormatter.ofPattern("HH:mm:ss");
	private static final String NO_DATA = "  (no data for this session)";

	private final ApiRetriever apiRetriever;

	public OpentelemetryApplication(ApiRetriever apiRetriever) {
		this.apiRetriever = apiRetriever;
	}

	static void main(String[] args) {
		SpringApplication.run(OpentelemetryApplication.class, args);
	}

	@Override
	public void run(String... args) throws Exception {
		// Smoke-test the new endpoints against one well-known session (2023 Singapore GP race).
		var meeting = apiRetriever.getMeetings().stream()
				.filter(m -> "Singapore".equals(m.circuitShortName()))
				.findFirst()
				.orElseThrow();
		var session = apiRetriever.getSessionsByMeeting(meeting.meetingKey()).stream()
				.filter(s -> "Race".equals(s.sessionType()))
				.findFirst()
				.orElseThrow();
		Long sessionKey = session.sessionKey();

		Map<Integer, String> driverNames = apiRetriever.getDriversBySession(sessionKey).stream()
				.collect(Collectors.toMap(Driver::driverNumber, Driver::nameAcronym, (a, b) -> a));

		System.out.println();
		System.out.println("==========================================================");
		System.out.println(meeting.meetingName() + " - " + session.sessionName() + " (session_key=" + sessionKey + ")");
		System.out.println("==========================================================");

		printPitStops(fetchSafely(() -> apiRetriever.getPitStopsBySession(sessionKey)), driverNames);
		printStartingGrid(fetchSafely(() -> apiRetriever.getStartingGridBySession(sessionKey)), driverNames);
		printSessionResult(fetchSafely(() -> apiRetriever.getSessionResultBySession(sessionKey)), driverNames);
		printTeamRadio(fetchSafely(() -> apiRetriever.getTeamRadioMessagesBySession(sessionKey)), driverNames);
		printOvertakes(fetchSafely(() -> apiRetriever.getOvertakesBySession(sessionKey)), driverNames);
		printDriverStandings(fetchSafely(() -> apiRetriever.getChampionshipDriverStandingsBySession(sessionKey)), driverNames);
		printTeamStandings(fetchSafely(() -> apiRetriever.getChampionshipTeamStandingsBySession(sessionKey)));
	}

	/**
	 * OpenF1 returns 404 "No results found" instead of an empty array when a session has no rows
	 * for an endpoint (e.g. starting grids are recorded against the qualifying session, not the race).
	 * Treat that as "no data" rather than a failure.
	 */
	private <T> List<T> fetchSafely(Supplier<List<T>> fetch) {
		try {
			return fetch.get();
		} catch (HttpClientErrorException.NotFound e) {
			return List.of();
		}
	}

	private void printPitStops(List<Pit> pitStops, Map<Integer, String> driverNames) {
		System.out.println();
		System.out.println("--- Pit stops (" + pitStops.size() + ") ---");
		if (pitStops.isEmpty()) {
			System.out.println(NO_DATA);
			return;
		}
		pitStops.stream()
				.sorted(Comparator.comparing(Pit::lapNumber, Comparator.nullsLast(Comparator.naturalOrder())))
				.forEach(pit -> System.out.printf("  lap %-3d  %-4s  stop %-6s  lane %-6s%n",
						orZero(pit.lapNumber()), name(driverNames, pit.driverNumber()),
						seconds(pit.stopDuration()), seconds(pit.laneDuration())));
	}

	private void printStartingGrid(List<StartingGridPosition> grid, Map<Integer, String> driverNames) {
		System.out.println();
		System.out.println("--- Starting grid (" + grid.size() + ") ---");
		if (grid.isEmpty()) {
			System.out.println(NO_DATA + " (grids are usually recorded against the qualifying session, not the race)");
			return;
		}
		grid.stream()
				.sorted(Comparator.comparing(StartingGridPosition::position, Comparator.nullsLast(Comparator.naturalOrder())))
				.forEach(row -> System.out.printf("  P%-2d  %-4s  %s%n",
						orZero(row.position()), name(driverNames, row.driverNumber()), lapTime(row.lapDuration())));
	}

	private void printSessionResult(List<SessionResult> results, Map<Integer, String> driverNames) {
		System.out.println();
		System.out.println("--- Session result (" + results.size() + ") ---");
		if (results.isEmpty()) {
			System.out.println(NO_DATA);
			return;
		}
		results.stream()
				.sorted(Comparator.comparing(SessionResult::position, Comparator.nullsLast(Comparator.naturalOrder())))
				.forEach(result -> System.out.printf("  %-4s %-4s  %2d laps   gap %-9s  %5.1f pts%s%n",
						position(result), name(driverNames, result.driverNumber()), orZero(result.numberOfLaps()),
						seconds(result.gapToLeader()), orZero(result.points()), status(result)));
	}

	private void printTeamRadio(List<TeamRadioMessage> messages, Map<Integer, String> driverNames) {
		System.out.println();
		System.out.println("--- Team radio (" + messages.size() + " total, showing first 5) ---");
		if (messages.isEmpty()) {
			System.out.println(NO_DATA);
			return;
		}
		messages.stream()
				.limit(5)
				.forEach(radio -> System.out.printf("  %s  %-4s  %s%n",
						timeOfDay(radio.date()), name(driverNames, radio.driverNumber()), radio.recordingUrl()));
	}

	private void printOvertakes(List<Overtake> overtakes, Map<Integer, String> driverNames) {
		System.out.println();
		System.out.println("--- Overtakes (" + overtakes.size() + " total, showing first 5) ---");
		if (overtakes.isEmpty()) {
			System.out.println(NO_DATA + " (this is a beta endpoint - coverage can be patchy on older sessions)");
			return;
		}
		overtakes.stream()
				.limit(5)
				.forEach(overtake -> System.out.printf("  %s  %-4s overtakes %-4s -> now P%d%n",
						timeOfDay(overtake.date()), name(driverNames, overtake.overtakingDriverNumber()),
						name(driverNames, overtake.overtakenDriverNumber()), overtake.position()));
	}

	private void printDriverStandings(List<ChampionshipDriverStanding> standings, Map<Integer, String> driverNames) {
		System.out.println();
		System.out.println("--- Championship standings: drivers (" + standings.size() + ") ---");
		if (standings.isEmpty()) {
			System.out.println(NO_DATA + " (this is a beta endpoint - coverage can be patchy on older sessions)");
			return;
		}
		standings.stream()
				.sorted(Comparator.comparing(ChampionshipDriverStanding::positionCurrent, Comparator.nullsLast(Comparator.naturalOrder())))
				.forEach(row -> System.out.printf("  P%-2d (was P%-2d)  %-4s  %6.1f pts (%+.1f)%n",
						orZero(row.positionCurrent()), orZero(row.positionStart()), name(driverNames, row.driverNumber()),
						orZero(row.pointsCurrent()), orZero(row.pointsCurrent()) - orZero(row.pointsStart())));
	}

	private void printTeamStandings(List<ChampionshipTeamStanding> standings) {
		System.out.println();
		System.out.println("--- Championship standings: teams (" + standings.size() + ") ---");
		if (standings.isEmpty()) {
			System.out.println(NO_DATA + " (this is a beta endpoint - coverage can be patchy on older sessions)");
			return;
		}
		standings.stream()
				.sorted(Comparator.comparing(ChampionshipTeamStanding::positionCurrent, Comparator.nullsLast(Comparator.naturalOrder())))
				.forEach(row -> System.out.printf("  P%-2d (was P%-2d)  %-22s  %6.1f pts (%+.1f)%n",
						orZero(row.positionCurrent()), orZero(row.positionStart()), row.teamName(),
						orZero(row.pointsCurrent()), orZero(row.pointsCurrent()) - orZero(row.pointsStart())));
	}

	private static String name(Map<Integer, String> driverNames, Integer driverNumber) {
		return driverNames.getOrDefault(driverNumber, "#" + driverNumber);
	}

	private static String position(SessionResult result) {
		return result.position() == null ? "-" : "P" + result.position();
	}

	private static String status(SessionResult result) {
		if (Boolean.TRUE.equals(result.dsq())) return "  [DSQ]";
		if (Boolean.TRUE.equals(result.dnf())) return "  [DNF]";
		if (Boolean.TRUE.equals(result.dns())) return "  [DNS]";
		return "";
	}

	private static String seconds(Double value) {
		return value == null ? "-" : String.format("%.1fs", value);
	}

	private static String lapTime(Double totalSeconds) {
		if (totalSeconds == null) {
			return "-";
		}
		long minutes = (long) (totalSeconds / 60);
		double remainder = totalSeconds - minutes * 60;
		return String.format("%d:%06.3f", minutes, remainder);
	}

	private static String timeOfDay(String isoDate) {
		return OffsetDateTime.parse(isoDate).format(TIME_OF_DAY);
	}

	private static int orZero(Integer value) {
		return value == null ? 0 : value;
	}

	private static double orZero(Double value) {
		return value == null ? 0.0 : value;
	}
}
