package io.github.sever0x.opentelemetry.replay.web;

import io.github.sever0x.opentelemetry.replay.BroadcastState;
import io.github.sever0x.opentelemetry.replay.Orchestrator;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * The REST trigger of phase 3 (ADR-0011), alongside the config-driven start of {@code ReplayRunner}.
 * {@code Orchestrator.start} was written to take the session key as an argument for exactly this.
 */
@RestController
public class ReplayController {

	private final Orchestrator orchestrator;

	public ReplayController(Orchestrator orchestrator) {
		this.orchestrator = orchestrator;
	}

	/**
	 * Starts the broadcast and returns at once - a race is two hours of timeline, so the request
	 * cannot wait for it.
	 *
	 * <p>Repeating the call while the session is on air changes nothing (ADR-0010), so a double click
	 * or a second tab needs no guard on the side of the caller. It now says so: {@code 409} rather
	 * than a second {@code 202} that would read as a second broadcast. A caller that only wants the
	 * session on air can treat both as success; one that wants a fresh run has to stop it first.
	 */
	@PostMapping("/replay/{sessionKey}")
	public ResponseEntity<BroadcastState> start(@PathVariable long sessionKey) {
		Orchestrator.StartResult result = orchestrator.start(sessionKey);
		HttpStatus status = result == Orchestrator.StartResult.STARTED ? HttpStatus.ACCEPTED : HttpStatus.CONFLICT;
		return ResponseEntity.status(status).body(orchestrator.state(sessionKey));
	}

	/**
	 * Stops the broadcast, and does not answer until it is really over - the sink drained, the thread
	 * gone. That is what lets a caller start a new run on the next line without two broadcasts of one
	 * session writing at the same time.
	 *
	 * <p>{@code 200} once stopped, {@code 404} if nothing was on air, {@code 504} if the broadcast did
	 * not unwind within the grace period. The last one is not a lie the caller can ignore: the old run
	 * may still be producing, so a restart on top of it would mix two runs.
	 */
	@DeleteMapping("/replay/{sessionKey}")
	public ResponseEntity<BroadcastState> stop(@PathVariable long sessionKey) {
		Orchestrator.StopResult result = orchestrator.stop(sessionKey);
		HttpStatus status = switch (result) {
			case STOPPED -> HttpStatus.OK;
			case NOT_RUNNING -> HttpStatus.NOT_FOUND;
			case TIMED_OUT -> HttpStatus.GATEWAY_TIMEOUT;
		};
		return ResponseEntity.status(status).body(orchestrator.state(sessionKey));
	}

	@GetMapping("/replay/{sessionKey}")
	public BroadcastState status(@PathVariable long sessionKey) {
		return orchestrator.state(sessionKey);
	}
}
