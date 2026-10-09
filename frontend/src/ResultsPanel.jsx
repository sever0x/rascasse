import {useMemo} from 'react';

const STATUS_BADGE = {DNF: 'badge-dnf', DNS: 'badge-dns', DSQ: 'badge-dsq'};

function text(value) {
	return value === null || value === undefined ? '' : String(value);
}

function driverLabel(codes, driverNumber) {
	return codes.get(driverNumber) ?? `#${driverNumber}`;
}

/** The points a driver or a team gained in the session, or nothing when it gained none. */
function gain(points, pointsStart) {
	const gained = points - pointsStart;
	return Number.isFinite(gained) && gained > 0 ? `+${gained}` : '';
}

function Classification({rows, codes}) {
	const qualifying = rows.some(row => row.q1 || row.q2 || row.q3);
	return (
		<table className="leaderboard results-table">
			<caption>Classification</caption>
			<thead>
				<tr>
					<th>Pos</th>
					<th>Driver</th>
					<th>Laps</th>
					<th>Time / gap</th>
					{qualifying && <><th>Q1</th><th>Q2</th><th>Q3</th></>}
					<th>Points</th>
					<th>Status</th>
				</tr>
			</thead>
			<tbody>
				{rows.map(row => (
					<tr key={row.driverNumber}>
						<td className="position">{row.position ?? '—'}</td>
						<td>{driverLabel(codes, row.driverNumber)}</td>
						<td>{text(row.laps)}</td>
						<td>{text(row.time ?? row.gap)}</td>
						{qualifying && <><td>{text(row.q1)}</td><td>{text(row.q2)}</td><td>{text(row.q3)}</td></>}
						<td>{text(row.points)}</td>
						<td>
							{STATUS_BADGE[row.status] && <span className={`badge ${STATUS_BADGE[row.status]}`}>{row.status}</span>}
						</td>
					</tr>
				))}
			</tbody>
		</table>
	);
}

function Grid({rows, codes}) {
	return (
		<table className="leaderboard results-table">
			<caption>Starting grid</caption>
			<thead>
				<tr><th>Pos</th><th>Driver</th><th>Lap time</th></tr>
			</thead>
			<tbody>
				{rows.map(row => (
					<tr key={row.driverNumber}>
						<td className="position">{row.position}</td>
						<td>{driverLabel(codes, row.driverNumber)}</td>
						<td>{text(row.lapTime)}</td>
					</tr>
				))}
			</tbody>
		</table>
	);
}

function Standings({caption, nameHeading, rows, label, after}) {
	return (
		<table className="leaderboard results-table">
			<caption>{caption}</caption>
			<thead>
				<tr><th>Pos</th><th>{nameHeading}</th><th>Points</th>{after && <th>Gained</th>}</tr>
			</thead>
			<tbody>
				{rows.map(row => (
					<tr key={label(row)}>
						<td className="position">{row.position}</td>
						<td>{label(row)}</td>
						<td>{text(row.points)}</td>
						{after && <td>{gain(row.points, row.pointsStart)}</td>}
					</tr>
				))}
			</tbody>
		</table>
	);
}

/**
 * The results of the session: the classification, the starting grid and the championship.
 *
 * The classification and the grid come only with `results`, which the server sends once the
 * broadcast has finished. Until then the panel holds no result: it does not hide one it has. The
 * grid shows only when the results carry one, as a qualifying does.
 *
 * The championship shows the standings before the session from `session.standingsBefore` until
 * `results` carries the standings after it. A session without standings - a practice, a qualifying -
 * shows no championship, and before its results the panel renders nothing.
 */
export default function ResultsPanel({results, session, rows}) {
	const codes = useMemo(
		() => new Map((rows ?? []).filter(row => row.code).map(row => [row.driverNumber, row.code])),
		[rows]
	);

	const before = session?.standingsBefore ?? null;
	const after = (results?.drivers?.length ?? 0) > 0 || (results?.teams?.length ?? 0) > 0;
	const drivers = after ? results.drivers : before?.drivers ?? [];
	const teams = after ? results.teams : before?.teams ?? [];
	const classification = results?.classification ?? [];
	const grid = results?.grid ?? [];

	if (!results && drivers.length === 0 && teams.length === 0) {
		return null;
	}

	return (
		<div className="results-panel">
			{classification.length > 0 && <Classification rows={classification} codes={codes}/>}
			{grid.length > 0 && <Grid rows={grid} codes={codes}/>}
			{(drivers.length > 0 || teams.length > 0) && (
				<>
					<h3 className="results-heading">{after ? 'Championship after the session' : 'Championship before the session'}</h3>
					{drivers.length > 0 && (
						<Standings caption="Drivers' championship" nameHeading="Driver" rows={drivers} after={after}
							label={row => driverLabel(codes, row.driverNumber)}/>
					)}
					{teams.length > 0 && (
						<Standings caption="Teams' championship" nameHeading="Team" rows={teams} after={after}
							label={row => row.teamName}/>
					)}
				</>
			)}
		</div>
	);
}
