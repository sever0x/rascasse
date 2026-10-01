package io.github.sever0x.opentelemetry.event;

import jakarta.annotation.Nullable;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * The state of one session as the processor last folded it from race control, weather and laps: the
 * value on {@code session.state}, keyed by the session key. Each state replaces the one before it
 * whole; it carries no history.
 *
 * <p>States are ordered by the pair {@code (runId, version)}, like {@link EnrichedRow}.
 * {@code eventTime} is the moment of the record that produced the state.
 *
 * <p>{@code qualifyingPart}, {@code partClock}, {@code knockoutFrom} and {@code eliminatedFrom} are
 * {@code null} outside qualifying. {@code drsEnabled} is {@code null} until race control first reports
 * on DRS. {@code sessionBestSectors} holds three sectors or none. {@code drivers} carries only the
 * drivers the session holds a fact about. {@code standingsBefore} is {@code null} until the first
 * record of the standings before the session arrives, and stays {@code null} in a session that has
 * none: a practice or a qualifying.
 *
 * <p>{@code runId} and {@code eventTime} are never {@code null}: the compact constructor rejects
 * them, so a state read without one fails to deserialize.
 */
public record SessionState(
		long sessionKey,
		Instant runId,
		long version,
		Instant eventTime,
		SessionPhase phase,
		@Nullable Integer qualifyingPart,
		@Nullable PartClock partClock,
		@Nullable Integer knockoutFrom,
		@Nullable Integer eliminatedFrom,
		TrackFlag trackFlag,
		List<Integer> yellowSectors,
		@Nullable Boolean drsEnabled,
		@Nullable Weather weather,
		@Nullable BestLap sessionBest,
		List<BestSector> sessionBestSectors,
		Map<Integer, DriverSessionFacts> drivers,
		@Nullable StandingsBefore standingsBefore
) {

	public SessionState {
		Objects.requireNonNull(runId, "runId");
		Objects.requireNonNull(eventTime, "eventTime");
	}
}
