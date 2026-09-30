package io.github.sever0x.opentelemetry.processor.state;

import io.github.sever0x.opentelemetry.event.EnrichedRow;
import jakarta.annotation.Nullable;

import java.time.Instant;

/**
 * One driver's accumulated state inside one run of a session, held in the {@code driver-state} store.
 * {@link #initial(Instant)} is what a newer {@code runId} resets the key to, so a restarted broadcast
 * starts every field over instead of carrying the previous run's position or roster.
 *
 * <p>{@code positionAnchor} is the first position seen this run and {@code positionAt} is the event
 * time of the last applied {@code position} record; neither travels in {@link EnrichedRow}.
 *
 * <p>Copies are made through {@link #toBuilder()} rather than the canonical constructor. The record
 * grows a field for every stream the processor learns to read, and a positional constructor call
 * repeated across the apply methods is where a field silently lands in the wrong slot.
 */
public record DriverState(
		Instant runId,
		long version,
		@Nullable Instant eventTime,
		@Nullable String code,
		@Nullable String fullName,
		@Nullable String teamName,
		@Nullable String teamColour,
		@Nullable Integer position,
		@Nullable Integer positionAnchor,
		@Nullable Instant positionAt,
		@Nullable String gapToLeader,
		@Nullable Instant intervalsAt,
		@Nullable Integer lapNumber,
		@Nullable Integer heldLapNumber,
		@Nullable Double heldLapDuration,
		@Nullable String lastLap,
		@Nullable String tyre,
		@Nullable Integer stintNumber,
		@Nullable Integer stintLapStart,
		@Nullable Integer tyreAgeAtStart
) {

	public static DriverState initial(Instant runId) {
		return new DriverState(runId, 0L, null, null, null, null, null, null, null, null,
				null, null, null, null, null, null, null, null, null, null);
	}

	public Builder toBuilder() {
		return new Builder(this);
	}

	/** The same state with the {@code position} watermark moved on and no field of the row changed. */
	public DriverState withPositionMark(Instant positionAt) {
		return toBuilder().positionAt(positionAt).build();
	}

	/**
	 * Converts to the row shape the topic, REST and SSE contracts carry. Called only once a record has
	 * been applied ({@code version > 0}), so {@code eventTime} is never {@code null} here even though
	 * the field allows it before the first application.
	 */
	public EnrichedRow toRow(DriverKey key) {
		Integer positionDelta = position == null || positionAnchor == null ? null : positionAnchor - position;
		return new EnrichedRow(key.sessionKey(), key.driverNumber(), runId, version, eventTime,
				code, fullName, teamName, teamColour, position, positionDelta,
				gapToLeader, lapNumber, lastLap, tyre, ageOfTyre(),
				null, null, null, null, null, null, null, null, null, null, null, null);
	}

	/**
	 * The age of the tyre fitted for this stint: the age it was fitted at plus the laps driven since
	 * the first lap on it. {@code stints} gives an age at a lap number, not a running one, which is why
	 * a lap record recomputes this.
	 *
	 * <p>The first lap on the tyre is {@code lap_start} for the first stint. For a later stint
	 * {@code lap_start} is the lap the driver pitted at the end of, so the first lap on the new tyre is
	 * the one after it, and the age on that out-lap is the age the tyre was fitted at. That holds in a
	 * race. In practice and qualifying OpenF1 flags {@code lap_start} itself as the out-lap, so there
	 * the age runs one lap behind.
	 *
	 * <p>{@code null} until a stint arrives; the age it was fitted at until a lap does. The lap the
	 * driver will pit on, which the stint record also carries, is never read.
	 */
	@Nullable
	public Integer ageOfTyre() {
		if (tyreAgeAtStart == null) {
			return null;
		}
		if (lapNumber == null || stintLapStart == null) {
			return tyreAgeAtStart;
		}
		int firstLapOnTyre = stintNumber != null && stintNumber > 1 ? stintLapStart + 1 : stintLapStart;
		return tyreAgeAtStart + Math.max(0, lapNumber - firstLapOnTyre);
	}

	/** Mutable copy of one state, so an apply method names the fields it changes and nothing else. */
	public static final class Builder {

		private final Instant runId;
		private long version;
		private Instant eventTime;
		private String code;
		private String fullName;
		private String teamName;
		private String teamColour;
		private Integer position;
		private Integer positionAnchor;
		private Instant positionAt;
		private String gapToLeader;
		private Instant intervalsAt;
		private Integer lapNumber;
		private Integer heldLapNumber;
		private Double heldLapDuration;
		private String lastLap;
		private String tyre;
		private Integer stintNumber;
		private Integer stintLapStart;
		private Integer tyreAgeAtStart;

		private Builder(DriverState state) {
			this.runId = state.runId();
			this.version = state.version();
			this.eventTime = state.eventTime();
			this.code = state.code();
			this.fullName = state.fullName();
			this.teamName = state.teamName();
			this.teamColour = state.teamColour();
			this.position = state.position();
			this.positionAnchor = state.positionAnchor();
			this.positionAt = state.positionAt();
			this.gapToLeader = state.gapToLeader();
			this.intervalsAt = state.intervalsAt();
			this.lapNumber = state.lapNumber();
			this.heldLapNumber = state.heldLapNumber();
			this.heldLapDuration = state.heldLapDuration();
			this.lastLap = state.lastLap();
			this.tyre = state.tyre();
			this.stintNumber = state.stintNumber();
			this.stintLapStart = state.stintLapStart();
			this.tyreAgeAtStart = state.tyreAgeAtStart();
		}

		/** Marks one change of the row: the version the readers order rows by, and the time it happened. */
		public Builder changedAt(Instant eventTime) {
			this.version++;
			this.eventTime = eventTime;
			return this;
		}

		public Builder code(@Nullable String code) {
			this.code = code;
			return this;
		}

		public Builder fullName(@Nullable String fullName) {
			this.fullName = fullName;
			return this;
		}

		public Builder teamName(@Nullable String teamName) {
			this.teamName = teamName;
			return this;
		}

		public Builder teamColour(@Nullable String teamColour) {
			this.teamColour = teamColour;
			return this;
		}

		public Builder position(@Nullable Integer position) {
			this.position = position;
			return this;
		}

		public Builder positionAnchor(@Nullable Integer positionAnchor) {
			this.positionAnchor = positionAnchor;
			return this;
		}

		public Builder positionAt(@Nullable Instant positionAt) {
			this.positionAt = positionAt;
			return this;
		}

		public Builder gapToLeader(@Nullable String gapToLeader) {
			this.gapToLeader = gapToLeader;
			return this;
		}

		public Builder intervalsAt(@Nullable Instant intervalsAt) {
			this.intervalsAt = intervalsAt;
			return this;
		}

		public Builder lapNumber(@Nullable Integer lapNumber) {
			this.lapNumber = lapNumber;
			return this;
		}

		/** The lap whose duration is held back until the next lap starts, and that duration. */
		public Builder heldLap(@Nullable Integer heldLapNumber, @Nullable Double heldLapDuration) {
			this.heldLapNumber = heldLapNumber;
			this.heldLapDuration = heldLapDuration;
			return this;
		}

		public Builder lastLap(@Nullable String lastLap) {
			this.lastLap = lastLap;
			return this;
		}

		/** Everything one {@code stints} record says, except the lap the driver will pit on. */
		public Builder stint(@Nullable Integer stintNumber, @Nullable Integer stintLapStart,
				@Nullable String tyre, @Nullable Integer tyreAgeAtStart) {
			this.stintNumber = stintNumber;
			this.stintLapStart = stintLapStart;
			this.tyre = tyre;
			this.tyreAgeAtStart = tyreAgeAtStart;
			return this;
		}

		public DriverState build() {
			return new DriverState(runId, version, eventTime, code, fullName, teamName, teamColour,
					position, positionAnchor, positionAt, gapToLeader, intervalsAt, lapNumber,
					heldLapNumber, heldLapDuration, lastLap, tyre, stintNumber, stintLapStart,
					tyreAgeAtStart);
		}
	}
}
