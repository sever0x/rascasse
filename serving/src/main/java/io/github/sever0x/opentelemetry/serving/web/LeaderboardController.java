package io.github.sever0x.opentelemetry.serving.web;

import io.github.sever0x.opentelemetry.serving.replay.ReplayLauncher;
import io.github.sever0x.opentelemetry.serving.store.LeaderboardRow;
import io.github.sever0x.opentelemetry.serving.store.LeaderboardStore;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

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
	 * Serves the current order and, on a cold session, starts the broadcast that will fill it.
	 *
	 * <p>Cold means "no rows yet" - cheap and honest, and its limits are known: a session whose
	 * broadcast has ended keeps its rows and so reads as hot for good (§3.5, §11). The reset before
	 * the trigger is what makes the fresh run visible at all: the monotonic upsert cannot tell a new
	 * run's early events from stale ones, and would silently reject every one of them (§3.3).
	 *
	 * <p>Yes, this is a GET with a side effect. ADR-0011 asks for it; the suppression window in
	 * {@link ReplayLauncher} and the idempotent {@code Orchestrator.start} are what make a double
	 * render or a browser prefetch harmless.
	 */
	@GetMapping("/{sessionKey}/leaderboard")
	public LeaderboardResponse leaderboard(@PathVariable long sessionKey) {
		List<LeaderboardRow> rows = store.snapshot(sessionKey);
		if (rows.isEmpty()) {
			store.resetSession(sessionKey);
			BroadcastStatus status = replayLauncher.trigger(sessionKey) ? BroadcastStatus.STARTING : BroadcastStatus.UNAVAILABLE;
			return new LeaderboardResponse(status, List.of());
		}
		BroadcastStatus status = replayLauncher.isRunning(sessionKey)
				.map(running -> running ? BroadcastStatus.LIVE : BroadcastStatus.FINISHED)
				.orElse(BroadcastStatus.UNAVAILABLE);
		return new LeaderboardResponse(status, rows);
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
