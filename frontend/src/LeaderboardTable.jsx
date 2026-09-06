/** A driver with no position yet is on the roster but the timeline has not reached them. */
export default function LeaderboardTable({rows}) {
	return (
		<table className="leaderboard">
			<thead>
			<tr>
				<th>Pos</th>
				<th>No</th>
				<th>Driver</th>
				<th>Team</th>
			</tr>
			</thead>
			<tbody>
			{rows.map(row => (
				<tr key={row.driverNumber}>
					<td className="position">{row.position ?? '-'}</td>
					<td>{row.driverNumber}</td>
					<td>
						<span className="colour" style={{background: `#${row.teamColour ?? '888888'}`}}/>
						<strong>{row.code}</strong> {row.fullName}
					</td>
					<td>{row.teamName}</td>
				</tr>
			))}
			</tbody>
		</table>
	);
}
