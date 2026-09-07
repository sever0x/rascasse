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

/** The REST face of the broadcast lifecycle: start one, stop one, ask what a session is doing. */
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
	 * <p>Repeating the call while the session is on air changes nothing, so a double click or a
	 * second tab needs no guard on the caller's side. The answer says which happened: {@code 409}
	 * rather than a second {@code 202} that would read as a second broadcast. A caller that only
	 * wants the session playing can treat both as success; one that wants a fresh run stops it first.
	 *
	 * <p>{@code 404} for a key the archive index does not carry. This port answers it itself, rather
	 * than leaving the guard to whoever calls it: the key is what the broadcast lock is taken on, so
	 * a key that can never play must be refused before anything is locked.
	 */
	@PostMapping("/replay/{sessionKey}")
	public ResponseEntity<BroadcastState> start(@PathVariable long sessionKey) {
		Orchestrator.StartResult result = orchestrator.start(sessionKey);
		HttpStatus status = switch (result) {
			case STARTED -> HttpStatus.ACCEPTED;
			case ALREADY_RUNNING -> HttpStatus.CONFLICT;
			case NOT_FOUND -> HttpStatus.NOT_FOUND;
		};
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
	 *
	 * <p>{@code 409} if a second run of the session took the lock while this call was waiting. The
	 * run named in the request is over, but the session is on air again, so the answer must not read
	 * as "free to start". The body carries the run that holds it now.
	 */
	@DeleteMapping("/replay/{sessionKey}")
	public ResponseEntity<BroadcastState> stop(@PathVariable long sessionKey) {
		Orchestrator.StopResult result = orchestrator.stop(sessionKey);
		HttpStatus status = switch (result) {
			case STOPPED -> HttpStatus.OK;
			case NOT_RUNNING -> HttpStatus.NOT_FOUND;
			case TIMED_OUT -> HttpStatus.GATEWAY_TIMEOUT;
			case SUPERSEDED -> HttpStatus.CONFLICT;
		};
		return ResponseEntity.status(status).body(orchestrator.state(sessionKey));
	}

	/**
	 * Drops the lock of a run that answered a stop with {@code 504}, so the session can be started
	 * again. An operator calls this by hand; nothing calls it automatically, and the read plane does
	 * not know it exists.
	 *
	 * <p>It is the unsafe half of the pair, and it is separate from {@code DELETE /replay/{key}} for
	 * that reason: the stuck run is not gone, only unreachable. It sends at most the record it had
	 * already handed to the sink, but it still holds a thread and shares the sink with whatever starts
	 * next.
	 *
	 * <p>{@code 200} once released, {@code 404} if no run of the session holds the lock - which is
	 * also the answer when the run ended by itself, or a newer one took the lock, while this call was
	 * reading. The body of the {@code 200} carries the released run under the phase {@code released};
	 * the session reads as played, not as never broadcast, so no reader starts it again on its own.
	 */
	@DeleteMapping("/replay/{sessionKey}/lock")
	public ResponseEntity<BroadcastState> release(@PathVariable long sessionKey) {
		Orchestrator.ReleaseResult result = orchestrator.forceRelease(sessionKey);
		HttpStatus status = switch (result) {
			case RELEASED -> HttpStatus.OK;
			case NOT_RUNNING -> HttpStatus.NOT_FOUND;
		};
		return ResponseEntity.status(status).body(orchestrator.state(sessionKey));
	}

	@GetMapping("/replay/{sessionKey}")
	public BroadcastState status(@PathVariable long sessionKey) {
		return orchestrator.state(sessionKey);
	}
}
