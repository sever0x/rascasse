package io.github.sever0x.opentelemetry.processor.state;

/**
 * Identifies one driver in one session: {@code "<sessionKey>:<driverNumber>"}. This is both the
 * {@code driver-state} store key and the key of the {@code leaderboard.enriched} record it produces,
 * so two sessions on air at once never collide over a driver number. No other code assembles the
 * string by hand.
 */
public record DriverKey(long sessionKey, int driverNumber) {

	public String format() {
		return sessionKey + ":" + driverNumber;
	}

	public static DriverKey parse(String key) {
		int separator = key.indexOf(':');
		return new DriverKey(Long.parseLong(key.substring(0, separator)), Integer.parseInt(key.substring(separator + 1)));
	}
}
