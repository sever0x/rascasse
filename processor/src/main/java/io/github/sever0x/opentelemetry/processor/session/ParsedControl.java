package io.github.sever0x.opentelemetry.processor.session;

import io.github.sever0x.opentelemetry.event.FeedKind;
import jakarta.annotation.Nullable;

import java.util.List;

/**
 * What one race control record says, read out of its fields and its text by {@link RaceControlParser}.
 *
 * <p>{@code flag} is the OpenF1 flag as is ({@code YELLOW}, {@code DOUBLE YELLOW}, {@code CLEAR},
 * {@code BLUE}, ...) and, for a safety car, {@code SC} or {@code VSC}. {@code driverNumbers} lists the
 * drivers the record names, the first one being the driver it is about; it is empty when it names
 * none. {@code penaltySeconds} is {@code 0} for a drive-through or a stop-and-go.
 * {@code deletedLapMillis} is the time of a deleted lap, and {@code null} when race control deleted a
 * lap without giving its time.
 */
public record ParsedControl(
		FeedKind kind,
		@Nullable String flag,
		@Nullable Integer sector,
		List<Integer> driverNumbers,
		@Nullable Integer lapNumber,
		@Nullable Integer qualifyingPart,
		@Nullable Action action,
		@Nullable Integer penaltySeconds,
		@Nullable Long deletedLapMillis,
		String message
) {

	/** The change a session status, safety car, DRS or investigation record announces. */
	public enum Action {
		STARTED,
		ABORTED,
		FINISHED,
		DEPLOYED,
		IN_THIS_LAP,
		ENDING,
		ENABLED,
		DISABLED,
		OPENED,
		CLOSED
	}

	public ParsedControl {
		driverNumbers = List.copyOf(driverNumbers);
	}

	/** A record whose text matches no known pattern. */
	static ParsedControl other(List<Integer> driverNumbers, @Nullable Integer lapNumber, String message) {
		return new ParsedControl(FeedKind.OTHER, null, null, driverNumbers, lapNumber, null, null, null, null, message);
	}

	/** The driver the record is about, or {@code null} when it names none. */
	@Nullable
	public Integer driver() {
		return driverNumbers.isEmpty() ? null : driverNumbers.getFirst();
	}
}
