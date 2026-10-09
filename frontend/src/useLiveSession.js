import {useEffect, useRef, useState} from 'react';

const RECONNECT_DELAYS_MS = [1000, 2000, 5000];

/** `runId` is an ISO-8601 `Instant`; a whole second serializes without a fractional part and a
 *  fractional one does not, so the strings are not lexically ordered. Compared as time instead. */
function runIdMillis(runId) {
	return runId == null ? null : Date.parse(runId);
}

/**
 * True when `candidate` carries a `(runId, version)` no lower than `current`'s. A newer run wins at
 * any version: its first state has `version = 1`, and the last state of the run before it has
 * hundreds.
 */
function supersedes(candidate, current) {
	if (!current) {
		return true;
	}
	const candidateRunId = runIdMillis(candidate.runId);
	const currentRunId = runIdMillis(current.runId);
	if (candidateRunId !== currentRunId) {
		return candidateRunId > currentRunId;
	}
	return candidate.version >= current.version;
}

/** What the hook holds between renders; `feed` is keyed by event `id`. */
function modelOf(envelope, lastSnapshotRunId) {
	return {
		rows: new Map((envelope.rows ?? []).map(r => [r.driverNumber, r])),
		session: envelope.session ?? null,
		feed: new Map((envelope.feed ?? []).map(event => [event.id, event])),
		results: envelope.results ?? null,
		laps: new Map((envelope.laps ?? []).map(progress => [progress.driverNumber, progress])),
		lastSnapshotRunId
	};
}

function viewOf(model) {
	return {
		rows: Array.from(model.rows.values()),
		session: model.session,
		feed: Array.from(model.feed.values()).sort((a, b) => Date.parse(a.eventTime) - Date.parse(b.eventTime)),
		results: model.results,
		laps: Array.from(model.laps.values())
	};
}

function initialState(sessionKey) {
	return {
		sessionKey,
		runId: null,
		status: null,
		rows: [],
		session: null,
		feed: [],
		results: null,
		laps: [],
		stale: false,
		playhead: null,
		speed: null,
		telemetry: null,
		playheadReceivedAt: null
	};
}

/**
 * Opens a session's live stream and keeps everything the dashboard shows of it: one row per driver
 * number, the session state, the feed, the results, each driver's open lap (`laps`), and the
 * broadcast clock (`playhead`, `speed`), and whether the run puts telemetry on air (`telemetry`, `null`
 * until a `status` frame says).
 *
 * A cold `GET .../leaderboard` starts the broadcast and gives the first state; the SSE connection
 * opened right after carries every update from then on. A `snapshot` frame replaces all of it at
 * once. A `delta` frame merges rows by driver number, a `laps` frame merges open laps the same way,
 * each by `(runId, version)`, and `session` and `results` frames replace
 * the object held, each only with a `(runId, version)` no lower than the one it replaces. A
 * `delta`, `laps` or `feed` frame whose own `runId` is older than the last snapshot's is dropped whole,
 * and so is a `session` or `results` frame that carries such a `runId`. Feed events are kept by
 * `id`, so an at-least-once repeat shows once, and come out ordered by `eventTime`.
 *
 * `runId` is the run of the last snapshot, `null` before the first one. `playheadReceivedAt` is the
 * wall time the last `status` frame arrived; `useBroadcastClock` runs the broadcast clock from both. A snapshot of a new run clears the playhead, since the one held
 * belongs to the run before.
 *
 * A dropped connection sets `stale` and retries with a 1s/2s/5s/5s.. backoff for as long as the
 * browser reports the source closed; a source still `CONNECTING` is left alone, since the browser
 * is already retrying it. The source is never closed on a terminal status (`finished`, `stopped`,
 * `failed`), so a restart triggered from another tab still reaches this one.
 *
 * The state carries the session key it belongs to. A render for another key shows the empty state
 * at once, before the effect has closed the old source.
 */
export function useLiveSession(sessionKey) {
	const [state, setState] = useState(() => initialState(sessionKey));
	const modelRef = useRef(modelOf({}, null));
	const sourceRef = useRef(null);
	const backoffStepRef = useRef(0);
	const retryTimerRef = useRef(null);
	const connectRef = useRef(() => {});

	useEffect(() => {
		modelRef.current = modelOf({}, null);
		backoffStepRef.current = 0;

		if (retryTimerRef.current) {
			clearTimeout(retryTimerRef.current);
			retryTimerRef.current = null;
		}
		if (sourceRef.current) {
			sourceRef.current.close();
			sourceRef.current = null;
		}

		if (!sessionKey) {
			return () => {};
		}

		let cancelled = false;

		const commit = (patch) => {
			const view = viewOf(modelRef.current);
			setState(previous => ({
				...(previous.sessionKey === sessionKey ? previous : initialState(sessionKey)),
				...view,
				...patch
			}));
		};

		const olderThanLastSnapshot = (runId) => {
			const lastRunId = runIdMillis(modelRef.current.lastSnapshotRunId);
			return lastRunId != null && runIdMillis(runId) < lastRunId;
		};

		const applySnapshot = (frame) => {
			const newRun = frame.runId !== modelRef.current.lastSnapshotRunId;
			modelRef.current = modelOf(frame, frame.runId);
			backoffStepRef.current = 0;
			const clock = newRun ? {playhead: null, speed: null, telemetry: null, playheadReceivedAt: null} : {};
			commit({runId: frame.runId ?? null, status: frame.status, stale: false, ...clock});
		};

		// Rows and open laps both merge per driver by `(runId, version)`.
		const mergeByDriver = (field, frame, entries) => {
			if (olderThanLastSnapshot(frame.runId)) {
				return;
			}
			const held = modelRef.current[field];
			let changed = false;
			for (const entry of entries) {
				if (supersedes(entry, held.get(entry.driverNumber))) {
					held.set(entry.driverNumber, entry);
					changed = true;
				}
			}
			if (changed) {
				commit({});
			}
		};

		// `session` and `results` share one rule, so one function applies both.
		const applyWhole = (field, next) => {
			if (olderThanLastSnapshot(next.runId) || !supersedes(next, modelRef.current[field])) {
				return;
			}
			modelRef.current[field] = next;
			commit({});
		};

		const applyFeed = (frame) => {
			if (olderThanLastSnapshot(frame.runId)) {
				return;
			}
			const feed = modelRef.current.feed;
			const before = feed.size;
			for (const event of frame.events) {
				feed.set(event.id, event);
			}
			if (feed.size !== before) {
				commit({});
			}
		};

		const applyStatus = (frame) => {
			commit({
				status: frame.status,
				playhead: frame.playhead ?? null,
				speed: frame.speed ?? null,
				telemetry: frame.telemetry ?? null,
				playheadReceivedAt: Date.now()
			});
		};

		const scheduleReconnect = () => {
			const step = Math.min(backoffStepRef.current, RECONNECT_DELAYS_MS.length - 1);
			backoffStepRef.current += 1;
			retryTimerRef.current = setTimeout(() => {
				if (!cancelled) {
					connectRef.current();
				}
			}, RECONNECT_DELAYS_MS[step]);
		};

		const connect = () => {
			const source = new EventSource(`/api/sessions/${sessionKey}/stream`);
			sourceRef.current = source;
			source.addEventListener('snapshot', event => applySnapshot(JSON.parse(event.data)));
			source.addEventListener('delta', event => {
				const frame = JSON.parse(event.data);
				mergeByDriver('rows', frame, frame.rows);
			});
			source.addEventListener('laps', event => {
				const frame = JSON.parse(event.data);
				mergeByDriver('laps', frame, frame.laps);
			});
			source.addEventListener('session', event => applyWhole('session', JSON.parse(event.data).state));
			source.addEventListener('feed', event => applyFeed(JSON.parse(event.data)));
			source.addEventListener('results', event => applyWhole('results', JSON.parse(event.data).results));
			source.addEventListener('status', event => applyStatus(JSON.parse(event.data)));
			source.onerror = () => {
				if (cancelled) {
					return;
				}
				commit({status: 'reconnecting', stale: true});
				if (source.readyState === EventSource.CLOSED) {
					scheduleReconnect();
				}
			};
		};
		connectRef.current = connect;

		const start = async () => {
			try {
				const response = await fetch(`/api/sessions/${sessionKey}/leaderboard`);
				if (cancelled) {
					return;
				}
				if (response.status === 404) {
					setState({...initialState(sessionKey), status: 'not-found'});
					return;
				}
				if (!response.ok) {
					throw new Error(`HTTP ${response.status}`);
				}
				const body = await response.json();
				if (cancelled) {
					return;
				}
				modelRef.current = modelOf(body, null);
				commit({status: body.status, stale: false});
				connect();
			} catch {
				if (!cancelled) {
					commit({status: 'unavailable', stale: false});
				}
			}
		};
		start();

		return () => {
			cancelled = true;
			if (retryTimerRef.current) {
				clearTimeout(retryTimerRef.current);
				retryTimerRef.current = null;
			}
			if (sourceRef.current) {
				sourceRef.current.close();
				sourceRef.current = null;
			}
		};
	}, [sessionKey]);

	// Lets the restart response - which already carries the fresh envelope - put it straight in,
	// rather than leaving the old run on screen until the round trip through Kafka and Redis
	// reaches this tab over SSE. Reopens the source if a stalled reconnect left it closed.
	const apply = (envelope) => {
		modelRef.current = modelOf(envelope, null);
		setState({...initialState(sessionKey), ...viewOf(modelRef.current), status: envelope.status});
		if (!sourceRef.current || sourceRef.current.readyState === EventSource.CLOSED) {
			connectRef.current();
		}
	};

	const {sessionKey: _ownKey, ...view} = state.sessionKey === sessionKey ? state : initialState(sessionKey);
	return {...view, apply};
}
