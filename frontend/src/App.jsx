import {useState} from 'react';
import SessionPicker from './SessionPicker.jsx';
import LeaderboardTable from './LeaderboardTable.jsx';
import RestartButton from './RestartButton.jsx';
import {useLeaderboard} from './useLeaderboard.js';

const STATUS_LABEL = {
	starting: 'broadcast starting',
	live: 'on air',
	finished: 'broadcast finished',
	stopped: 'broadcast stopped',
	failed: 'broadcast failed',
	unavailable: 'replay unavailable'
};

export default function App() {
	const [sessionKey, setSessionKey] = useState(null);
	const {status, rows, apply} = useLeaderboard(sessionKey);

	return (
		<main>
			<h1>F1 replay leaderboard</h1>
			<div className="controls">
				<SessionPicker sessionKey={sessionKey} onChange={setSessionKey}/>
				{/* The answer to the restart carries the fresh envelope, so the table clears at once
				    instead of showing the old order until the next poll comes round. */}
				<RestartButton sessionKey={sessionKey} onRestarted={apply}/>
			</div>
			{/* The status is what keeps an empty table from meaning four different things at once. */}
			{status && <p className="status">{STATUS_LABEL[status] ?? status}</p>}
			<LeaderboardTable rows={rows}/>
		</main>
	);
}
