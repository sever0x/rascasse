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

import java.util.List;
import java.util.Map;
import java.util.Optional;

/** The read plane's whole public surface (DESIGN-phase3-serving §6.1). */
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
	 * Serves the current order and, on a session nobody has broadcast yet, starts the broadcast that
	 * will fill it.
	 *
	 * <p>"Nobody has broadcast it yet" is what replay says, not what the table looks like. Reading it
	 * off an empty read-model answered a different question and got this one wrong twice over: a
	 * session that had just been reset read as never played, and every poll of a table still waiting
	 * for its roster started the same broadcast again.
	 *
	 * <p>Nothing is cleared here any more either. The run epoch makes a second run win on
	 * {@code (runId, eventTime)} whatever its event time, so the fresh run overwrites the old order
	 * on its own - and the reset that used to make that possible is now only on the restart path,
	 * where a viewer asked for it.
	 *
	 * <p>The limit worth naming: replay holds the phase in memory, so after replay restarts every
	 * session reads as never played, and opening a finished one broadcasts it again. That is
	 * ADR-0011 doing what it says; the epoch is what makes the table follow the new run rather than
	 * sit on the old finishing order. Phase 5 moves the phase into shared storage with a TTL
	 * (ADR-0014).
	 *
	 * <p>Yes, this is a GET with a side effect. ADR-0011 asks for it; the suppression window in
	 * {@link ReplayLauncher} and the idempotent {@code Orchestrator.start} are what make a double
	 * render or a browser prefetch harmless.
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
			BroadcastStatus status = replayLauncher.trigger(sessionKey) ? BroadcastStatus.STARTING : BroadcastStatus.UNAVAILABLE;
			return new LeaderboardResponse(status, rows);
		}
		return new LeaderboardResponse(BroadcastStatus.of(phase), rows);
	}

	/**
	 * Plays the session again from the start, on request.
	 *
	 * <p>The order is the whole content of this method. Stop first, and wait for replay to confirm
	 * the run is really over: a second broadcast started on top of a first one that is still
	 * producing would have two runs of one session writing at once, the older one further along the
	 * timeline. Then clear the table - the epoch does not delete a driver the new run has no record
	 * for, and an empty table that fills reads better than a finishing order that rewinds. Then
	 * start, past the suppression window, which is meant for polls and would otherwise swallow the
	 * one call the viewer actually asked for.
	 *
	 * <p>{@code 502} if replay could not confirm the stop. Nothing is cleared in that case: the old
	 * run may still be writing, and wiping the table under it would leave the viewer watching a
	 * broadcast whose first half is missing.
	 */
	@PostMapping("/{sessionKey}/restart")
	public ResponseEntity<LeaderboardResponse> restart(@PathVariable long sessionKey) {
		if (!replayLauncher.stop(sessionKey)) {
			return ResponseEntity.status(HttpStatus.BAD_GATEWAY)
					.body(new LeaderboardResponse(BroadcastStatus.UNAVAILABLE, store.snapshot(sessionKey)));
		}
		store.resetSession(sessionKey);
		BroadcastStatus status = replayLauncher.start(sessionKey) ? BroadcastStatus.STARTING : BroadcastStatus.UNAVAILABLE;
		return ResponseEntity.accepted().body(new LeaderboardResponse(status, List.of()));
	}

	/**
	 * Kept from ARCHITECTURE §5.5 for symmetry and for curl. The frontend does not need it: the same
	 * answer already rides along in the leaderboard envelope.
	 */
	@GetMapping("/{sessionKey}/status")
	public Map<String, Boolean> status(@PathVariable long sessionKey) {
		return Map.of("running", replayLauncher.isRunning(sessionKey).orElse(false));
	}
}
