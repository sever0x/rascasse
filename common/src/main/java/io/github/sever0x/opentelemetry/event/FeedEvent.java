package io.github.sever0x.opentelemetry.event;

import jakarta.annotation.Nullable;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;

/**
 * One event of the session feed: a race control message, an overtake, a team radio clip or a pit
 * stop. The value on {@code session.feed}, keyed by the session key. An event never changes after it
 * appears, so it has no version.
 *
 * <p>{@code id} is {@link #idOf} of the raw record the event came from.
 *
 * <p>{@code runId} and {@code eventTime} are never {@code null}: the compact constructor rejects
 * them, so an event read without one fails to deserialize.
 */
public record FeedEvent(
		long sessionKey,
		Instant runId,
		String id,
		Instant eventTime,
		FeedKind kind,
		@Nullable Integer lapNumber,
		List<Integer> driverNumbers,
		@Nullable String message,
		@Nullable String flag,
		@Nullable Integer sector,
		@Nullable Integer position,
		@Nullable String recordingUrl,
		@Nullable String compound,
		@Nullable Integer tyreAgeAtStart
) {

	private static final int ID_BYTES = 8;

	public FeedEvent {
		Objects.requireNonNull(runId, "runId");
		Objects.requireNonNull(eventTime, "eventTime");
	}

	/**
	 * The id of the event made from one raw record: the first 16 hex digits of SHA-256 over the UTF-8
	 * bytes of {@code type}, {@code eventTime} ({@link Instant#toString()}) and {@code payloadJson},
	 * joined by a line feed. The processor sends at least once, so the same record can come twice; it
	 * gets the same id both times, so a reader can tell the repeat by its id.
	 *
	 * @param type        the {@code RawEvent.type()} of the record
	 * @param payloadJson the OpenF1 record as JSON text; the same record must give the same text
	 */
	public static String idOf(String type, Instant eventTime, String payloadJson) {
		String input = type + '\n' + eventTime + '\n' + payloadJson;
		byte[] digest = sha256().digest(input.getBytes(StandardCharsets.UTF_8));
		return HexFormat.of().formatHex(digest, 0, ID_BYTES);
	}

	private static MessageDigest sha256() {
		try {
			return MessageDigest.getInstance("SHA-256");
		} catch (NoSuchAlgorithmException e) {
			throw new IllegalStateException("Every Java platform must support SHA-256", e);
		}
	}
}
