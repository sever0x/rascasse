package io.github.sever0x.opentelemetry.serving.store;

import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.script.DefaultRedisScript;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;

/**
 * Loads a Lua script with the text of {@code redis/marker.lua} in front of it. The run-marker check
 * lives in that one file, and every script on a session's keys runs it before its own body.
 */
final class SessionScripts {

	private static final String MARKER = "redis/marker.lua";

	private SessionScripts() {
	}

	static DefaultRedisScript<String> withMarker(String location) {
		DefaultRedisScript<String> script = new DefaultRedisScript<>();
		script.setScriptText(read(MARKER) + "\n" + read(location));
		script.setResultType(String.class);
		return script;
	}

	private static String read(String location) {
		try {
			return new ClassPathResource(location).getContentAsString(StandardCharsets.UTF_8);
		} catch (IOException e) {
			throw new UncheckedIOException("Cannot read the Redis script " + location, e);
		}
	}
}
