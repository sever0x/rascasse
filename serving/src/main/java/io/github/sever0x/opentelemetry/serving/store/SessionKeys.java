package io.github.sever0x.opentelemetry.serving.store;

import java.time.Duration;
import java.util.List;

/**
 * The six Redis keys of one session and the TTL they share. Every script gets all six, in the order
 * of {@link #all}, because the run marker guards every data key: a newer run wipes all five at once.
 */
final class SessionKeys {

	static final Duration TTL = Duration.ofHours(24);

	private SessionKeys() {
	}

	/** {@code KEYS[1..6]} of every script, in the order {@code marker.lua} reads them. */
	static List<String> all(long sessionKey) {
		return List.of(rows(sessionKey), versions(sessionKey), marker(sessionKey),
				state(sessionKey), results(sessionKey), feed(sessionKey));
	}

	static String rows(long sessionKey) {
		return "lb:" + sessionKey;
	}

	static String versions(long sessionKey) {
		return "lb:" + sessionKey + ":ver";
	}

	static String marker(long sessionKey) {
		return "lb:" + sessionKey + ":run";
	}

	static String state(long sessionKey) {
		return "lb:" + sessionKey + ":state";
	}

	static String results(long sessionKey) {
		return "lb:" + sessionKey + ":results";
	}

	static String feed(long sessionKey) {
		return "lb:" + sessionKey + ":feed";
	}
}
