import {useEffect, useRef, useState} from 'react';

const RECONNECT_DELAYS_MS = [1000, 2000, 5000];

/** `runId` is an ISO-8601 `Instant`; a whole second serializes without a fractional part and a
 *  fractional one does not, so the strings are not lexically ordered. Compared as time instead. */
function runIdMillis(runId) {
	return runId == null ? null : Date.parse(runId);
}

/** True when `candidate` carries a `(runId, version)` no lower than `current`'s, for one driver. */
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

/**
 * Opens the leaderboard's live stream and keeps one row per driver number.
 *
 * A cold `GET .../leaderboard` starts the broadcast and gives the first state; the SSE connection
 * opened right after carries every update from then on. A `snapshot` frame always replaces the
 * table; a `delta` frame merges by driver number, keeping the row with the higher
 * `(runId, version)` per driver, and is dropped whole when its own `runId` is older than the last
 * snapshot's.
 *
 * A dropped connection sets `stale` and retries with a 1s/2s/5s/5s.. backoff for as long as the
 * browser reports the source closed; a source still `CONNECTING` is left alone, since the browser
 * is already retrying it. The source is never closed on a terminal status (`finished`, `stopped`,
 * `failed`), so a restart triggered from another tab still reaches this one.
 */
export function useLiveLeaderboard(sessionKey) {
	const [state, setState] = useState({status: null, rows: [], stale: false});
	const rowsRef = useRef(new Map());
	const sourceRef = useRef(null);
	const lastSnapshotRunIdRef = useRef(null);
	const backoffStepRef = useRef(0);
	const retryTimerRef = useRef(null);
	const connectRef = useRef(() => {});

	const commit = (patch) => {
		setState(previous => ({...previous, rows: Array.from(rowsRef.current.values()), ...patch}));
	};

	useEffect(() => {
		rowsRef.current = new Map();
		lastSnapshotRunIdRef.current = null;
		backoffStepRef.current = 0;
		setState({status: null, rows: [], stale: false});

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

		const applySnapshot = (frame) => {
			rowsRef.current = new Map(frame.rows.map(r => [r.driverNumber, r]));
			lastSnapshotRunIdRef.current = frame.runId;
			backoffStepRef.current = 0;
			commit({status: frame.status, stale: false});
		};

		const applyDelta = (frame) => {
			const lastRunId = runIdMillis(lastSnapshotRunIdRef.current);
			if (lastRunId != null && runIdMillis(frame.runId) < lastRunId) {
				return;
			}
			let changed = false;
			for (const r of frame.rows) {
				if (supersedes(r, rowsRef.current.get(r.driverNumber))) {
					rowsRef.current.set(r.driverNumber, r);
					changed = true;
				}
			}
			if (changed) {
				commit({});
			}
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
			source.addEventListener('delta', event => applyDelta(JSON.parse(event.data)));
			source.addEventListener('status', event => commit({status: JSON.parse(event.data).status}));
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
					setState({status: 'not-found', rows: [], stale: false});
					return;
				}
				if (!response.ok) {
					throw new Error(`HTTP ${response.status}`);
				}
				const body = await response.json();
				if (cancelled) {
					return;
				}
				rowsRef.current = new Map(body.rows.map(r => [r.driverNumber, r]));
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
	// rather than leaving the old table on screen until the round trip through Kafka and Redis
	// reaches this tab over SSE. Reopens the source if a stalled reconnect left it closed.
	const apply = (envelope) => {
		rowsRef.current = new Map((envelope.rows ?? []).map(r => [r.driverNumber, r]));
		lastSnapshotRunIdRef.current = null;
		commit({status: envelope.status, stale: false});
		if (!sourceRef.current || sourceRef.current.readyState === EventSource.CLOSED) {
			connectRef.current();
		}
	};

	return {...state, apply};
}
