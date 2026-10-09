package io.github.sever0x.opentelemetry.processor.session;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.DriverStanding;
import io.github.sever0x.opentelemetry.event.GridRow;
import io.github.sever0x.opentelemetry.event.ResultRow;
import io.github.sever0x.opentelemetry.event.ResultStatus;
import io.github.sever0x.opentelemetry.event.SessionResults;
import io.github.sever0x.opentelemetry.event.TeamStanding;
import io.github.sever0x.opentelemetry.processor.state.Payloads;
import jakarta.annotation.Nullable;
import tools.jackson.databind.JsonNode;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;

/**
 * Builds {@link SessionResults} from the records replay sends after the timeline: the classification,
 * the starting grid and the championship standings.
 *
 * <p>Each record replaces its own row - by driver, or by team for the team standings - so a repeat
 * of the stream gives the same results. Lists stay ordered by place, and a driver OpenF1 does not
 * place comes last. {@code apply} keeps the header of the results it was given; the caller raises the
 * version when the value changed. A record this build cannot read, or of any other stream, changes
 * nothing and throws nothing.
 *
 * <p>In a race {@code duration} is the race time and {@code gap_to_leader} a number or the
 * {@code +N LAP(S)} text; in practice {@code duration} is the best lap. In qualifying both are
 * {@code [Q1, Q2, Q3]} arrays: the times go to {@code q1..q3}, and the gaps are not carried.
 */
public final class ResultsFacts {

	private static final Comparator<Integer> PLACE = Comparator.nullsLast(Comparator.naturalOrder());

	private ResultsFacts() {
	}

	public static SessionResults empty(long sessionKey, Instant runId, Instant eventTime) {
		return new SessionResults(sessionKey, runId, 0L, eventTime, List.of(), List.of(), List.of(), List.of());
	}

	public static SessionResults apply(SessionResults results, StreamType type, JsonNode payload) {
		try {
			return switch (type) {
				case SESSION_RESULT -> withRow(results, classification(payload));
				case STARTING_GRID -> withGrid(results, grid(payload));
				case CHAMPIONSHIP_DRIVERS -> withDriver(results, driverStanding(payload));
				case CHAMPIONSHIP_TEAMS -> withTeam(results, teamStanding(payload));
				default -> results;
			};
		} catch (RuntimeException e) {
			return results;
		}
	}

	@Nullable
	private static ResultRow classification(JsonNode payload) {
		Integer driver = Payloads.intField(payload, "driver_number");
		if (driver == null) {
			return null;
		}
		Integer position = Payloads.intField(payload, "position");
		Integer laps = Payloads.intField(payload, "number_of_laps");
		ResultStatus status = status(payload);
		if (SessionPayloads.isArray(payload, "duration")) {
			return new ResultRow(position, driver, laps, null, null, null, part(payload, 0), part(payload, 1), part(payload, 2), status);
		}
		Long duration = SessionPayloads.millis(payload, "duration");
		return new ResultRow(position, driver, laps, duration == null ? null : TimeText.lap(duration), gap(payload),
				Payloads.doubleField(payload, "points"), null, null, null, status);
	}

	private static ResultStatus status(JsonNode payload) {
		if (SessionPayloads.flag(payload, "dsq")) {
			return ResultStatus.DSQ;
		}
		if (SessionPayloads.flag(payload, "dns")) {
			return ResultStatus.DNS;
		}
		return SessionPayloads.flag(payload, "dnf") ? ResultStatus.DNF : ResultStatus.CLASSIFIED;
	}

	@Nullable
	private static String part(JsonNode payload, int index) {
		Long millis = SessionPayloads.millisAt(payload, "duration", index);
		return millis == null ? null : TimeText.lap(millis);
	}

	/** A number is {@code +x.xxx} and {@code 0} (the leader) is none; text such as {@code +1 LAP} stays as is. */
	@Nullable
	private static String gap(JsonNode payload) {
		JsonNode gap = payload.get("gap_to_leader");
		if (gap == null || gap.isNull()) {
			return null;
		}
		if (gap.isNumber()) {
			long millis = Math.round(gap.doubleValue() * 1000);
			return millis == 0 ? null : TimeText.gap(millis);
		}
		return Payloads.stringField(payload, "gap_to_leader");
	}

	@Nullable
	private static GridRow grid(JsonNode payload) {
		Integer position = Payloads.intField(payload, "position");
		Integer driver = Payloads.intField(payload, "driver_number");
		if (position == null || driver == null) {
			return null;
		}
		Long lap = SessionPayloads.millis(payload, "lap_duration");
		return new GridRow(position, driver, lap == null ? null : TimeText.lap(lap));
	}

	@Nullable
	private static DriverStanding driverStanding(JsonNode payload) {
		Integer driver = Payloads.intField(payload, "driver_number");
		Integer position = Payloads.intField(payload, "position_current");
		Integer positionStart = Payloads.intField(payload, "position_start");
		Double points = Payloads.doubleField(payload, "points_current");
		Double pointsStart = Payloads.doubleField(payload, "points_start");
		if (driver == null || position == null || positionStart == null || points == null || pointsStart == null) {
			return null;
		}
		return new DriverStanding(driver, position, positionStart, points, pointsStart);
	}

	@Nullable
	private static TeamStanding teamStanding(JsonNode payload) {
		String team = Payloads.stringField(payload, "team_name");
		Integer position = Payloads.intField(payload, "position_current");
		Integer positionStart = Payloads.intField(payload, "position_start");
		Double points = Payloads.doubleField(payload, "points_current");
		Double pointsStart = Payloads.doubleField(payload, "points_start");
		if (team == null || position == null || positionStart == null || points == null || pointsStart == null) {
			return null;
		}
		return new TeamStanding(team, position, positionStart, points, pointsStart);
	}

	private static SessionResults withRow(SessionResults results, @Nullable ResultRow row) {
		if (row == null) {
			return results;
		}
		List<ResultRow> rows = replaced(results.classification(), row, ResultRow::driverNumber,
				Comparator.comparing(ResultRow::position, PLACE).thenComparing(ResultRow::driverNumber));
		return new SessionResults(results.sessionKey(), results.runId(), results.version(), results.eventTime(),
				rows, results.grid(), results.drivers(), results.teams());
	}

	private static SessionResults withGrid(SessionResults results, @Nullable GridRow row) {
		if (row == null) {
			return results;
		}
		List<GridRow> rows = replaced(results.grid(), row, GridRow::driverNumber,
				Comparator.comparing(GridRow::position).thenComparing(GridRow::driverNumber));
		return new SessionResults(results.sessionKey(), results.runId(), results.version(), results.eventTime(),
				results.classification(), rows, results.drivers(), results.teams());
	}

	private static SessionResults withDriver(SessionResults results, @Nullable DriverStanding row) {
		if (row == null) {
			return results;
		}
		List<DriverStanding> rows = replaced(results.drivers(), row, DriverStanding::driverNumber,
				Comparator.comparing(DriverStanding::position).thenComparing(DriverStanding::driverNumber));
		return new SessionResults(results.sessionKey(), results.runId(), results.version(), results.eventTime(),
				results.classification(), results.grid(), rows, results.teams());
	}

	private static SessionResults withTeam(SessionResults results, @Nullable TeamStanding row) {
		if (row == null) {
			return results;
		}
		List<TeamStanding> rows = replaced(results.teams(), row, TeamStanding::teamName,
				Comparator.comparing(TeamStanding::position).thenComparing(TeamStanding::teamName));
		return new SessionResults(results.sessionKey(), results.runId(), results.version(), results.eventTime(),
				results.classification(), results.grid(), results.drivers(), rows);
	}

	/** {@code rows} with the row of the same owner as {@code row} replaced by it, in {@code order}. */
	private static <T> List<T> replaced(List<T> rows, T row, Function<T, Object> owner, Comparator<T> order) {
		List<T> copy = new ArrayList<>(rows.size() + 1);
		for (T held : rows) {
			if (!Objects.equals(owner.apply(held), owner.apply(row))) {
				copy.add(held);
			}
		}
		copy.add(row);
		copy.sort(order);
		return List.copyOf(copy);
	}
}
