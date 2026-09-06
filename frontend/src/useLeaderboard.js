import {useEffect, useState} from 'react';

/**
 * Polls the leaderboard once a second.
 *
 * Polling is not a stand-in for WebSocket here: `position` carries 300 records per race, so at 25x
 * the table changes about once a second anyway. The interval matches the source.
 *
 * Two protections guard a session switch. The state reset below runs on every change of
 * `sessionKey`, so the old session's rows are gone at once rather than sitting under the new
 * label until the first poll answers. The AbortController guards the request in flight: without
 * it, a late answer for the old session could still land after the reset, in the new session's
 * table.
 */
export function useLeaderboard(sessionKey) {
	const [state, setState] = useState({status: null, rows: []});

	useEffect(() => {
		setState({status: null, rows: []});
		if (!sessionKey) {
			return;
		}
		const controller = new AbortController();
		let cancelled = false;

		const poll = async () => {
			try {
				const response = await fetch(`/api/sessions/${sessionKey}/leaderboard`, {signal: controller.signal});
				if (!response.ok) {
					throw new Error(`HTTP ${response.status}`);
				}
				const body = await response.json();
				if (!cancelled) {
					setState(body);
				}
			} catch (error) {
				if (!cancelled && error.name !== 'AbortError') {
					setState(previous => ({...previous, status: 'unavailable'}));
				}
			}
		};

		poll();
		const timer = setInterval(poll, 1000);
		return () => {
			cancelled = true;
			clearInterval(timer);
			controller.abort();
		};
	}, [sessionKey]);

	// `apply` lets a call that already answered with an envelope - the restart - put it straight in,
	// rather than leaving the old order on screen until the next poll comes round.
	return {...state, apply: setState};
}
