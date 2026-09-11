function cell(value) {
	return value === null || value === undefined ? '' : value;
}

function formatDelta(delta) {
	if (delta === null || delta === undefined) {
		return '';
	}
	return delta > 0 ? `+${delta}` : `${delta}`;
}

/** Race is the only session type with a gap to the leader; every other session shows a dash for
 *  the whole column, and so does the leader's own row in a race. */
function gapCellText(row, sessionType) {
	if (sessionType !== 'Race' || row.position === 1) {
		return '—';
	}
	return cell(row.gapToLeader);
}

/** A driver with no position yet is on the roster but the timeline has not reached them. A `null`
 *  field renders as an empty cell everywhere except the gap column (see `gapCellText`). */
export default function LeaderboardTable({rows, sessionType, stale}) {
	return (
		<table className={stale ? 'leaderboard stale' : 'leaderboard'}>
			<thead>
			<tr>
				<th>Pos</th>
				<th>+/-</th>
				<th>No</th>
				<th>Driver</th>
				<th>Team</th>
				<th>Gap</th>
				<th>Lap</th>
				<th>Last lap</th>
				<th>Tyre</th>
				<th>Age</th>
			</tr>
			</thead>
			<tbody>
			{rows.map(row => (
				<tr key={row.driverNumber}>
					<td className="position">{cell(row.position)}</td>
					<td>{formatDelta(row.positionDelta)}</td>
					<td>{row.driverNumber}</td>
					<td>
						<span className="colour" style={{background: `#${row.teamColour ?? '888888'}`}}/>
						<strong>{cell(row.code)}</strong> {cell(row.fullName)}
					</td>
					<td>{cell(row.teamName)}</td>
					<td>{gapCellText(row, sessionType)}</td>
					<td>{cell(row.lapNumber)}</td>
					<td>{cell(row.lastLap)}</td>
					<td>{cell(row.tyre)}</td>
					<td>{cell(row.tyreAge)}</td>
				</tr>
			))}
			</tbody>
		</table>
	);
}
