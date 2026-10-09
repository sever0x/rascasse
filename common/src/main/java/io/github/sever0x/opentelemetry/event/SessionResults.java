package io.github.sever0x.opentelemetry.event;

import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * The results of one session: classification, starting grid and championship standings. The value on
 * {@code session.results}, keyed by the session key. It is built from the streams
 * {@code StreamType} marks {@code AFTER_TIMELINE}.
 *
 * <p>Results are ordered by the pair {@code (runId, version)}, like {@link EnrichedRow}. A list is
 * empty when the session has no such stream: a practice has no grid and no standings.
 *
 * <p>{@code runId} and {@code eventTime} are never {@code null}: the compact constructor rejects
 * them, so a result read without one fails to deserialize.
 */
public record SessionResults(
		long sessionKey,
		Instant runId,
		long version,
		Instant eventTime,
		List<ResultRow> classification,
		List<GridRow> grid,
		List<DriverStanding> drivers,
		List<TeamStanding> teams
) {

	public SessionResults {
		Objects.requireNonNull(runId, "runId");
		Objects.requireNonNull(eventTime, "eventTime");
	}
}
