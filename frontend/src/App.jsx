import {useState} from 'react';
import SessionPicker from './SessionPicker.jsx';
import LeaderboardTable from './LeaderboardTable.jsx';
import RestartButton from './RestartButton.jsx';
import DashboardLayout from './DashboardLayout.jsx';
import SessionHeader from './SessionHeader.jsx';
import FeedPanel from './FeedPanel.jsx';
import RadioPanel from './RadioPanel.jsx';
import {BLOCK_IDS} from './blocks.js';
import {useLiveSession} from './useLiveSession.js';
import {useBroadcastClock} from './useBroadcastClock.js';
import {STATUS_LABEL} from './statusLabels.js';

/** A block that has no content yet: its title only. */
function Placeholder({title}) {
	return <h2>{title}</h2>;
}

function inBlock(id, content) {
	return [id, <section data-block={id}>{content}</section>];
}

/**
 * The dashboard of one session. `summary` is the session picked from the archive list; `live` is
 * everything its stream has sent. Each block sits in the grid under its id from `blocks.js`.
 *
 * The header and the radio are keyed by the session key, so another session mounts them fresh: the
 * header forgets the air time it held for the last session, and the radio starts switched off with
 * nothing queued.
 */
export default function App() {
	const [summary, setSummary] = useState(null);
	const sessionKey = summary?.sessionKey ?? null;
	const live = useLiveSession(sessionKey);
	const clock = useBroadcastClock(live);

	const blocks = Object.fromEntries([
		inBlock(BLOCK_IDS.SESSION_HEADER, (
			<SessionHeader key={sessionKey} session={live.session} summary={summary} clock={clock} status={live.status}/>
		)),
		inBlock(BLOCK_IDS.TIMING_TOWER, (
			<LeaderboardTable
				rows={live.rows}
				sessionType={summary?.sessionType}
				stale={live.stale}
				session={live.session}
				feed={live.feed}
				laps={live.laps}
				scheduledLaps={summary?.scheduledLaps ?? null}
				clock={clock}
			/>
		)),
		inBlock(BLOCK_IDS.RACE_CONTROL_FEED, <FeedPanel feed={live.feed} rows={live.rows}/>),
		inBlock(BLOCK_IDS.TEAM_RADIO, <RadioPanel key={sessionKey} feed={live.feed} rows={live.rows}/>),
		inBlock(BLOCK_IDS.RESULTS, <Placeholder title="Results"/>)
	]);

	return (
		<main>
			<h1>F1 replay leaderboard</h1>
			<div className="controls">
				<SessionPicker session={summary} onChange={setSummary}/>
				<RestartButton sessionKey={sessionKey} onRestarted={live.apply}/>
			</div>
			{live.status && <p className="status">{STATUS_LABEL[live.status] ?? live.status}</p>}
			<DashboardLayout blocks={blocks}/>
		</main>
	);
}
