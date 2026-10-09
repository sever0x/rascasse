import {useState} from 'react';

/**
 * Plays the selected session again from the start.
 *
 * Disabled while the request is in flight, because the request is not quick: serving stops the old
 * broadcast and waits for replay to confirm the run is really over before it starts a new one, and
 * that wait is what stops two runs of one session writing at once. A second click in the meantime
 * would queue a second stop-and-start behind the first.
 */
export default function RestartButton({sessionKey, onRestarted}) {
	const [busy, setBusy] = useState(false);
	const [error, setError] = useState(null);

	if (!sessionKey) {
		return null;
	}

	const restart = async () => {
		setBusy(true);
		setError(null);
		try {
			const response = await fetch(`/api/sessions/${sessionKey}/restart`, {method: 'POST'});
			if (!response.ok) {
				// 502 covers both halves: replay did not confirm the stop, so nothing was cleared and
				// the old run may still be on air, or the start after it was refused, so the table is
				// cleared and nothing will fill it. A proxy failure sends no envelope at all, which is
				// why the body is never parsed here - the message has to hold without one.
				throw new Error('replay did not confirm the restart');
			}
			const body = await response.json();
			onRestarted(body);
		} catch (cause) {
			setError(cause.message);
		} finally {
			setBusy(false);
		}
	};

	return (
		<span className="restart">
			<button type="button" className="btn btn-primary" onClick={restart} disabled={busy}>
				<span className={busy ? 'btn-icon icon-restart is-spinning' : 'btn-icon icon-restart'} aria-hidden="true"/>
				{busy ? 'Restarting...' : 'Restart'}
			</button>
			{error && <span className="restart-error" role="alert">{error}</span>}
		</span>
	);
}
