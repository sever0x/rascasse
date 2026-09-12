package io.github.sever0x.opentelemetry.serving.web;

import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

/** The live half of the read plane's surface: one SSE connection per viewer, per session. */
@RestController
@RequestMapping("/api/sessions")
public class LeaderboardStreamController {

	private final LeaderboardStream stream;
	private final SessionCatalog sessionCatalog;

	public LeaderboardStreamController(LeaderboardStream stream, SessionCatalog sessionCatalog) {
		this.stream = stream;
		this.sessionCatalog = sessionCatalog;
	}

	/**
	 * Opens the stream. The key is checked against the archive before an emitter is created, the same
	 * way the poll path checks it - a key nobody ingested gets a 404 instead of a connection that sits
	 * open reporting {@code unavailable} forever.
	 */
	@GetMapping(value = "/{sessionKey}/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
	public SseEmitter stream(@PathVariable long sessionKey) {
		if (!sessionCatalog.isReplayable(sessionKey)) {
			throw new ResponseStatusException(HttpStatus.NOT_FOUND, "No complete session " + sessionKey + " in the archive");
		}
		return stream.subscribe(sessionKey);
	}
}
