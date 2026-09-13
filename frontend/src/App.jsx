import {useState} from 'react';
import SessionPicker from './SessionPicker.jsx';
import LeaderboardTable from './LeaderboardTable.jsx';
import RestartButton from './RestartButton.jsx';
import {useLiveLeaderboard} from './useLiveLeaderboard.js';
import {STATUS_LABEL} from './statusLabels.js';

export default function App() {
	const [session, setSession] = useState(null);
	const {status, rows, stale, apply} = useLiveLeaderboard(session?.sessionKey ?? null);

	return (
		<main>
			<h1>F1 replay leaderboard</h1>
			<div className="controls">
				<SessionPicker session={session} onChange={setSession}/>
				<RestartButton sessionKey={session?.sessionKey ?? null} onRestarted={apply}/>
			</div>
			{status && <p className="status">{STATUS_LABEL[status] ?? status}</p>}
			<LeaderboardTable rows={rows} sessionType={session?.sessionType} stale={stale}/>
		</main>
	);
}
