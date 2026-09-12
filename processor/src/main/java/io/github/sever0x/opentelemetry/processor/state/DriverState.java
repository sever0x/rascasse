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
		@Nullable Instant positionAt
) {

	public static DriverState initial(Instant runId) {
		return new DriverState(runId, 0L, null, null, null, null, null, null, null, null);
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
				null, null, null, null, null);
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

		public DriverState build() {
			return new DriverState(runId, version, eventTime, code, fullName, teamName, teamColour,
					position, positionAnchor, positionAt);
		}
	}
}
