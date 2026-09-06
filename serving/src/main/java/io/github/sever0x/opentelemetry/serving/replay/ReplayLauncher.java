package io.github.sever0x.opentelemetry.serving.replay;

import io.github.sever0x.opentelemetry.serving.properties.ServingProperties;
import jakarta.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The serving side of the broadcast trigger: opening a session that is not on air starts its replay,
 * and the restart button stops and starts one on request. Three rules hold it together.
 *
 * <p><b>A failure here must not fail the read.</b> Every call is wrapped and the timeout is short,
 * because the trigger runs inside the thread serving a leaderboard GET: a replay that is down
 * degrades the dashboard to a table with a status, never to a 500.
 *
 * <p><b>Idempotence is not enough; frequency matters too.</b> Replay already refuses a second start
 * of a running session, but while a session sits idle every poll - one per second, per tab - would
 * make that call synchronously. The suppression window and the state cache keep the repeat out of
 * the hot path.
 *
 * <p><b>The stop is not the hot path.</b> {@link #stop} waits for the broadcast to unwind and drain,
 * which replay allows ten seconds for, so it runs on a second client with a timeout long enough to
 * see that through; on the short one it would report failure on a stop that worked. {@link #start}
 * needs no such client - replay submits the run and answers at once - and it also serves the poll
 * path, where a long budget would hold a viewer's request. Both ignore the suppression window: a
 * restart the viewer asked for must not be swallowed by a poll that ran a second earlier.
 */
@Component
public class ReplayLauncher {

	private static final Logger LOG = LoggerFactory.getLogger(ReplayLauncher.class);

	/**
	 * How long a state answer is reused. Polling is per-second and per-tab, while the answer only
	 * changes when a broadcast starts or ends, so this collapses many tabs into roughly one call a
	 * second without letting the status visibly lag.
	 *
	 * <p>It covers the failed answer too, which is the more expensive of the two to repeat: a cached
	 * success saves an HTTP call, a cached failure saves a timeout. With replay down, an uncached
	 * poll pins the thread serving it for the whole connect-plus-read budget.
	 */
	private static final Duration STATE_TTL = Duration.ofSeconds(1);

	/**
	 * Neither map is pruned. {@code lastTriggered} is bounded by the archive, since the controller
	 * answers 404 for a key the index does not carry before any trigger runs. {@code stateCache} is
	 * not: the phase is read before the key is checked, so a client asking for keys that do not exist
	 * adds one small entry each. Bounding it means checking the key first, which costs an index read
	 * on every poll.
	 */
	private final ConcurrentHashMap<Long, Instant> lastTriggered = new ConcurrentHashMap<>();
	private final ConcurrentHashMap<Long, CachedState> stateCache = new ConcurrentHashMap<>();

	private final RestClient restClient;
	private final RestClient lifecycleClient;
	private final Duration triggerWindow;

	public ReplayLauncher(ServingProperties servingProperties) {
		ServingProperties.Replay replay = servingProperties.getReplay();
		this.restClient = client(replay.getBaseUrl(), replay.getTimeout());
		this.lifecycleClient = client(replay.getBaseUrl(), replay.getLifecycleTimeout());
		this.triggerWindow = replay.getTriggerWindow();
	}

	private static RestClient client(String baseUrl, Duration timeout) {
		SimpleClientHttpRequestFactory requestFactory = new SimpleClientHttpRequestFactory();
		requestFactory.setConnectTimeout(timeout);
		requestFactory.setReadTimeout(timeout);
		return RestClient.builder().baseUrl(baseUrl).requestFactory(requestFactory).build();
	}

	/**
	 * Asks replay to broadcast the session, at most once per trigger window. The poll path.
	 *
	 * @return {@code true} if replay accepted the request or one is already in flight for this
	 *         window; {@code false} if replay could not be reached
	 */
	public boolean trigger(long sessionKey) {
		Instant now = Instant.now();
		Instant previous = lastTriggered.get(sessionKey);
		if (previous != null && previous.plus(triggerWindow).isAfter(now)) {
			return true;
		}
		// Recorded before the call, not after: the point is to stop the next poll from making the
		// same synchronous call, and that holds whether this one succeeds or times out.
		lastTriggered.put(sessionKey, now);
		return start(sessionKey);
	}

	/**
	 * Asks replay to broadcast the session now, window or no window.
	 *
	 * @return {@code true} if the session is on air as a result - a broadcast that was already
	 *         running (409) counts, since the caller wanted it playing, not necessarily fresh
	 */
	public boolean start(long sessionKey) {
		try {
			restClient.post()
					.uri("/replay/{sessionKey}", sessionKey)
					.retrieve()
					.onStatus(status -> status == HttpStatus.CONFLICT, (request, response) -> {})
					.toBodilessEntity();
			invalidate(sessionKey);
			LOG.info("Triggered the broadcast of session {}", sessionKey);
			return true;
		} catch (Exception e) {
			LOG.warn("Could not trigger the broadcast of session {}: {}", sessionKey, e.toString());
			return false;
		}
	}

	/**
	 * Stops the broadcast and waits for replay to confirm it is really over.
	 *
	 * <p>The confirmation is what makes a restart safe. Replay answers {@code 200} once the thread of
	 * the run has unwound and its sink is drained, {@code 404} if nothing was on air - both mean the
	 * session is free. A {@code 504} means the old run may still be producing, and starting a second
	 * one on top of it would have two broadcasts of one session writing at once.
	 *
	 * @return {@code true} if the session is free to be started again
	 */
	public boolean stop(long sessionKey) {
		try {
			lifecycleClient.delete()
					.uri("/replay/{sessionKey}", sessionKey)
					.retrieve()
					.onStatus(status -> status == HttpStatus.NOT_FOUND, (request, response) -> {})
					.toBodilessEntity();
			invalidate(sessionKey);
			return true;
		} catch (Exception e) {
			LOG.warn("Could not stop the broadcast of session {}: {}", sessionKey, e.toString());
			return false;
		}
	}

	/**
	 * What replay says this session is doing.
	 *
	 * <p>"Could not be reached" is cached like any other answer, for the same window. See
	 * {@link #STATE_TTL} for why the failure is the one that has to be.
	 *
	 * @return empty if replay could not be reached - which the caller reports as a status of its own
	 *         rather than guessing between "never played" and "finished"
	 */
	public Optional<BroadcastState> state(long sessionKey) {
		CachedState cached = stateCache.get(sessionKey);
		if (cached != null && cached.expiresAt.isAfter(Instant.now())) {
			return Optional.ofNullable(cached.state);
		}
		try {
			BroadcastState state = restClient.get()
					.uri("/replay/{sessionKey}", sessionKey)
					.retrieve()
					.body(BroadcastState.class);
			cache(sessionKey, state);
			return Optional.ofNullable(state);
		} catch (Exception e) {
			LOG.warn("Could not read the broadcast state of session {}: {}", sessionKey, e.toString());
			cache(sessionKey, null);
			return Optional.empty();
		}
	}

	/** Whether replay currently has this session on air. */
	public Optional<Boolean> isRunning(long sessionKey) {
		return state(sessionKey).map(state -> state.phase() == BroadcastPhase.RUNNING);
	}

	private void cache(long sessionKey, @Nullable BroadcastState state) {
		stateCache.put(sessionKey, new CachedState(state, Instant.now().plus(STATE_TTL)));
	}

	/**
	 * Drops the cached state after a call that changed it. Without this a restart would keep
	 * reporting the phase from before the button was pressed for up to a second. It clears a cached
	 * failure too, which is the point on the path where a stop or a start has just proved replay is
	 * answering again.
	 */
	private void invalidate(long sessionKey) {
		stateCache.remove(sessionKey);
	}

	/** A {@code null} state is the cached form of "replay could not be reached". */
	private record CachedState(@Nullable BroadcastState state, Instant expiresAt) {}
}
