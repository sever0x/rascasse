import {useCallback} from 'react';

/**
 * Runs the broadcast clock between `status` frames: the time on air now is the last `playhead`
 * plus the wall time since that frame arrived, times the broadcast `speed`. Each `status` frame
 * sets the clock to its own `playhead`, so a drift of the estimate lasts until the next frame.
 *
 * Takes what `useLiveSession` returns. The clock advances only while the status is `live`; a
 * finished, stopped or failed broadcast holds its last `playhead`. Returns a function, not a time,
 * so a caller reads it on its own timer instead of re-rendering on every tick here. The function
 * gives epoch milliseconds, or `null` before the first `playhead`.
 */
export function useBroadcastClock({status, playhead, speed, playheadReceivedAt}) {
	return useCallback(() => {
		if (playhead == null) {
			return null;
		}
		const at = Date.parse(playhead);
		if (status !== 'live' || playheadReceivedAt == null) {
			return at;
		}
		return at + (Date.now() - playheadReceivedAt) * (speed ?? 1);
	}, [status, playhead, speed, playheadReceivedAt]);
}
