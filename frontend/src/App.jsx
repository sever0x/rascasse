import {useState} from 'react';
import SessionPicker from './SessionPicker.jsx';
import LeaderboardTable from './LeaderboardTable.jsx';
import {useLeaderboard} from './useLeaderboard.js';

const STATUS_LABEL = {
	starting: 'broadcast starting',
	live: 'on air',
	finished: 'broadcast finished',
	unavailable: 'replay unavailable'
};

export default function App() {
	const [sessionKey, setSessionKey] = useState(null);
	const {status, rows} = useLeaderboard(sessionKey);

	return (
		<main>
			<h1>F1 replay leaderboard</h1>
			<SessionPicker sessionKey={sessionKey} onChange={setSessionKey}/>
			{/* The status is what keeps an empty table from meaning four different things at once. */}
			{status && <p className="status">{STATUS_LABEL[status] ?? status}</p>}
			<LeaderboardTable rows={rows}/>
		</main>
	);
}
