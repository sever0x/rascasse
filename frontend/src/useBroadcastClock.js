import {useCallback, useRef} from 'react';

/**
 * Runs the broadcast clock between `status` frames: the time on air now is the last `playhead`
 * plus the wall time since that frame arrived, times the broadcast `speed`. A `status` frame ahead
 * of the estimate moves the clock to its own `playhead`.
 *
 * Takes what `useLiveSession` returns. The clock advances only while the status is `live`; a
 * finished, stopped or failed broadcast holds its last value. Returns a function, not a time, so a
 * caller reads it on its own timer instead of re-rendering on every tick here. The function gives
 * epoch milliseconds, or `null` before the first `playhead`.
 *
 * Within one run the clock never goes back. A dropped connection sets the status to
 * `reconnecting`, which stops the estimate at the bare last `playhead` - at 25x up to 25 seconds
 * behind what the clock already showed - and a status frame can land a little behind the
 * estimate. In both cases the clock holds the highest value it gave. A snapshot of another run, or
 * a `null` playhead, starts it again from that run's own `playhead`.
 */
export function useBroadcastClock({runId = null, status, playhead, speed, playheadReceivedAt}) {
	const highestRef = useRef({runId: null, at: null});

	return useCallback(() => {
		if (playhead == null) {
			highestRef.current = {runId, at: null};
			return null;
		}
		const at = Date.parse(playhead);
		const estimate = status !== 'live' || playheadReceivedAt == null
			? at
			: at + (Date.now() - playheadReceivedAt) * (speed ?? 1);
		const highest = highestRef.current;
		const value = highest.runId === runId && highest.at != null ? Math.max(highest.at, estimate) : estimate;
		highestRef.current = {runId, at: value};
		return value;
	}, [runId, status, playhead, speed, playheadReceivedAt]);
}
