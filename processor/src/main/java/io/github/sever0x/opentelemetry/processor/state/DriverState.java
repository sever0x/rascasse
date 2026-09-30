package io.github.sever0x.opentelemetry.processor.state;

import io.github.sever0x.opentelemetry.event.EnrichedRow;
import io.github.sever0x.opentelemetry.processor.topology.LapReveal.HeldLap;
import io.github.sever0x.opentelemetry.processor.topology.LapReveal.Revealed;
import jakarta.annotation.Nullable;

import java.time.Instant;
import java.util.List;

/**
 * One driver's accumulated state inside one run of a session, held in the {@code driver-state} store.
 * {@link #initial(Instant)} is what a newer {@code runId} resets the key to, so a restarted broadcast
 * starts every field over instead of carrying the previous run's position or roster.
 *
 * <p>{@code positionAnchor} is the first position seen this run and {@code positionAt} is the event
 * time of the last applied {@code position} record; neither travels in {@link EnrichedRow}. Nor does
 * {@code heldLap}: the lap whose record has arrived but which the screen may show only once the next
 * lap opens. The fields from {@code lastLap} to {@code stSpeed} are what it showed of the lap before.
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
		@Nullable String interval,
		@Nullable Instant intervalsAt,
		@Nullable Integer lapNumber,
		@Nullable Boolean pitOutLap,
		@Nullable HeldLap heldLap,
		@Nullable String lastLap,
		@Nullable String sector1,
		@Nullable String sector2,
		@Nullable String sector3,
		@Nullable List<Integer> segments1,
		@Nullable List<Integer> segments2,
		@Nullable List<Integer> segments3,
		@Nullable Integer i1Speed,
		@Nullable Integer i2Speed,
		@Nullable Integer stSpeed,
		@Nullable String tyre,
		@Nullable Integer stintNumber,
		@Nullable Integer stintLapStart,
		@Nullable Integer tyreAgeAtStart
) {

	public static DriverState initial(Instant runId) {
		return new DriverState(runId, 0L, null, null, null, null, null, null, null, null,
				null, null, null, null, null, null, null, null, null, null, null, null, null, null, null,
				null, null, null, null, null);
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
	 *
	 * <p>The pit stops are counted from the stint number, one for every stint after the first, so they
	 * and the tyre age come from the same record. The lap the driver will pit on is never read.
	 */
	public EnrichedRow toRow(DriverKey key) {
		Integer positionDelta = position == null || positionAnchor == null ? null : positionAnchor - position;
		return new EnrichedRow(key.sessionKey(), key.driverNumber(), runId, version, eventTime,
				code, fullName, teamName, teamColour, position, positionDelta,
				gapToLeader, lapNumber, lastLap, tyre, ageOfTyre(),
				interval, sector1, sector2, sector3, segments1, segments2, segments3,
				i1Speed, i2Speed, stSpeed, stintNumber == null ? null : stintNumber - 1, pitOutLap);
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
		private String interval;
		private Instant intervalsAt;
		private Integer lapNumber;
		private Boolean pitOutLap;
		private HeldLap heldLap;
		private String lastLap;
		private String sector1;
		private String sector2;
		private String sector3;
		private List<Integer> segments1;
		private List<Integer> segments2;
		private List<Integer> segments3;
		private Integer i1Speed;
		private Integer i2Speed;
		private Integer stSpeed;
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
			this.interval = state.interval();
			this.intervalsAt = state.intervalsAt();
			this.lapNumber = state.lapNumber();
			this.pitOutLap = state.pitOutLap();
			this.heldLap = state.heldLap();
			this.lastLap = state.lastLap();
			this.sector1 = state.sector1();
			this.sector2 = state.sector2();
			this.sector3 = state.sector3();
			this.segments1 = state.segments1();
			this.segments2 = state.segments2();
			this.segments3 = state.segments3();
			this.i1Speed = state.i1Speed();
			this.i2Speed = state.i2Speed();
			this.stSpeed = state.stSpeed();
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

		public Builder interval(@Nullable String interval) {
			this.interval = interval;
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

		public Builder pitOutLap(@Nullable Boolean pitOutLap) {
			this.pitOutLap = pitOutLap;
			return this;
		}

		/** The lap held back until the next lap starts. */
		public Builder heldLap(@Nullable HeldLap heldLap) {
			this.heldLap = heldLap;
			return this;
		}

		/** Everything shown of the lap before, set at once so no part of it is left from an older lap. */
		public Builder revealed(Revealed revealed) {
			this.lastLap = revealed.lastLap();
			this.sector1 = revealed.sector1();
			this.sector2 = revealed.sector2();
			this.sector3 = revealed.sector3();
			this.segments1 = revealed.segments1();
			this.segments2 = revealed.segments2();
			this.segments3 = revealed.segments3();
			this.i1Speed = revealed.i1Speed();
			this.i2Speed = revealed.i2Speed();
			this.stSpeed = revealed.stSpeed();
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
					position, positionAnchor, positionAt, gapToLeader, interval, intervalsAt, lapNumber,
					pitOutLap, heldLap, lastLap, sector1, sector2, sector3, segments1, segments2, segments3,
					i1Speed, i2Speed, stSpeed, tyre, stintNumber, stintLapStart, tyreAgeAtStart);
		}
	}
}
