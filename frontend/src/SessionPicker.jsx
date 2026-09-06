import {useEffect, useState} from 'react';

/** Sessions come from the archive index, so the list is there before any broadcast has run. */
export default function SessionPicker({sessionKey, onChange}) {
	const [sessions, setSessions] = useState([]);

	useEffect(() => {
		fetch('/api/sessions')
			.then(response => response.json())
			.then(setSessions)
			.catch(() => setSessions([]));
	}, []);

	return (
		<select value={sessionKey ?? ''} onChange={event => onChange(Number(event.target.value) || null)}>
			<option value="">Select a session</option>
			{sessions.map(session => (
				<option key={session.sessionKey} value={session.sessionKey}>
					{session.year} {session.country} - {session.sessionName}
				</option>
			))}
		</select>
	);
}
