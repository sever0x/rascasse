package io.github.sever0x.opentelemetry.serving.web;

import io.github.sever0x.opentelemetry.serving.replay.BroadcastPhase;
import io.github.sever0x.opentelemetry.serving.replay.BroadcastState;
import io.github.sever0x.opentelemetry.serving.replay.ReplayLauncher;
import io.github.sever0x.opentelemetry.serving.store.LeaderboardRow;
import io.github.sever0x.opentelemetry.serving.store.LeaderboardStore;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.util.List;
import java.util.Map;
import java.util.Optional;

/** The read plane's whole public surface. */
@RestController
@RequestMapping("/api/sessions")
public class LeaderboardController {

	private final LeaderboardStore store;
	private final SessionCatalog sessionCatalog;
	private final ReplayLauncher replayLauncher;

	public LeaderboardController(LeaderboardStore store, SessionCatalog sessionCatalog, ReplayLauncher replayLauncher) {
		this.store = store;
		this.sessionCatalog = sessionCatalog;
		this.replayLauncher = replayLauncher;
	}

	@GetMapping
	public List<SessionSummary> sessions() {
		return sessionCatalog.listSessions();
	}

	/**
	 * Serves the current order, and starts the broadcast if nobody has this session on air.
	 *
	 * <p>"Nobody has it on air" is what replay's phase says, not what the table looks like. A table
	 * can be empty because the roster has not landed yet, and polling one of those must not start a
	 * second broadcast. Nothing is cleared here either: a newer run outranks an older one in the
	 * store on its own.
	 *
	 * <p>A GET with a side effect, kept harmless by the suppression window in {@link ReplayLauncher}
	 * and by a start that refuses a session already running - so a double render or a browser
	 * prefetch costs nothing.
	 *
	 * <p>The key is checked against the archive on the cold branch only. A key the index does not
	 * carry gets a 404 rather than a broadcast replay fails on for good; the check stays out of the
	 * other branches because it reads the index blob and this method answers every poll of every tab.
	 *
	 * <p>The limit: replay holds the phase in memory. After replay restarts, every session reads as
	 * never played, and opening a finished one broadcasts it again.
	 */
	@GetMapping("/{sessionKey}/leaderboard")
	public LeaderboardResponse leaderboard(@PathVariable long sessionKey) {
		List<LeaderboardRow> rows = store.snapshot(sessionKey);
		Optional<BroadcastState> state = replayLauncher.state(sessionKey);
		if (state.isEmpty()) {
			return new LeaderboardResponse(BroadcastStatus.UNAVAILABLE, rows);
		}
		BroadcastPhase phase = state.get().phase();
		if (phase == BroadcastPhase.IDLE) {
			requireReplayable(sessionKey);
			BroadcastStatus status = replayLauncher.trigger(sessionKey) ? BroadcastStatus.STARTING : BroadcastStatus.UNAVAILABLE;
			return new LeaderboardResponse(status, rows);
		}
		return new LeaderboardResponse(BroadcastStatus.of(phase), rows);
	}

	/**
	 * Plays the session again from the start, on request.
	 *
	 * <p>The order is the content of this method. Stop first and wait for replay to confirm the run
	 * is over, or a second broadcast would write alongside a first one still producing and further
	 * along the timeline. Then clear, because the store overwrites a driver the new run reports but
	 * does not drop one it never mentions. Then start, past the suppression window, which is meant
	 * for polls and would otherwise swallow the one call the viewer asked for.
	 *
	 * <p>The clear is not a barrier. Replay confirms the old run's records are in Kafka, not that
	 * serving has consumed them, so a tail still unread is applied after the delete and puts those
	 * rows back for a moment. It converges, because a newer run outranks an older one in the store.
	 *
	 * <p>{@code 404} for a key the archive does not carry, before anything is stopped or cleared.
	 * {@code 502} if replay could not confirm the stop, and nothing is cleared then - the old run may
	 * still be writing, and wiping the table under it would leave the viewer watching a broadcast
	 * whose first half is missing. {@code 502} again if the start was refused, because the table is
	 * cleared by then and nothing will fill it.
	 */
	@PostMapping("/{sessionKey}/restart")
	public ResponseEntity<LeaderboardResponse> restart(@PathVariable long sessionKey) {
		requireReplayable(sessionKey);
		if (!replayLauncher.stop(sessionKey)) {
			return ResponseEntity.status(HttpStatus.BAD_GATEWAY)
					.body(new LeaderboardResponse(BroadcastStatus.UNAVAILABLE, store.snapshot(sessionKey)));
		}
		store.resetSession(sessionKey);
		if (!replayLauncher.start(sessionKey)) {
			return ResponseEntity.status(HttpStatus.BAD_GATEWAY)
					.body(new LeaderboardResponse(BroadcastStatus.UNAVAILABLE, List.of()));
		}
		return ResponseEntity.accepted().body(new LeaderboardResponse(BroadcastStatus.STARTING, List.of()));
	}

	/** Kept for curl. The frontend does not need it - the leaderboard envelope carries the same answer. */
	@GetMapping("/{sessionKey}/status")
	public Map<String, Boolean> status(@PathVariable long sessionKey) {
		return Map.of("running", replayLauncher.isRunning(sessionKey).orElse(false));
	}

	/**
	 * Guards the two places that ask replay to play something. A read that starts no broadcast is
	 * still answered normally, because the read-model may hold rows whose index entry has gone.
	 */
	private void requireReplayable(long sessionKey) {
		if (!sessionCatalog.isReplayable(sessionKey)) {
			throw new ResponseStatusException(HttpStatus.NOT_FOUND, "No complete session " + sessionKey + " in the archive");
		}
	}
}
