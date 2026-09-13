import {useEffect, useState} from 'react';

/**
 * Sessions come from the archive index, so the list is there before any broadcast has run.
 *
 * The effect checks `response.ok` because a failed GET still answers with a body that parses.
 * Spring's default error body is a JSON object, so `response.json()` succeeds and `.catch` never
 * runs; without the status check the object would reach the state and the render below would throw
 * on `.map`. The `Array.isArray` guard is the second half of the same protection: whatever lands in
 * the state, the render produces a select and not an exception.
 *
 * The `cancelled` flag drops an answer that arrives after the cleanup. `StrictMode` fires the
 * effect twice in dev, so the flag also keeps the first run from writing state after its teardown.
 *
 * Reports the whole selected session, not just its key, so the caller has `sessionType` without a
 * second lookup.
 */
export default function SessionPicker({session, onChange}) {
	const [sessions, setSessions] = useState([]);

	useEffect(() => {
		let cancelled = false;

		const load = async () => {
			try {
				const response = await fetch('/api/sessions');
				if (!response.ok) {
					throw new Error(`HTTP ${response.status}`);
				}
				const body = await response.json();
				if (!cancelled) {
					setSessions(body);
				}
			} catch {
				if (!cancelled) {
					setSessions([]);
				}
			}
		};

		load();
		return () => {
			cancelled = true;
		};
	}, []);

	const options = Array.isArray(sessions) ? sessions : [];

	const handleChange = (event) => {
		const key = Number(event.target.value) || null;
		onChange(options.find(candidate => candidate.sessionKey === key) ?? null);
	};

	return (
		<select value={session?.sessionKey ?? ''} onChange={handleChange}>
			<option value="">Select a session</option>
			{options.map(candidate => (
				<option key={candidate.sessionKey} value={candidate.sessionKey}>
					{candidate.year} {candidate.country} - {candidate.sessionName}
				</option>
			))}
		</select>
	);
}
