import {useEffect, useState} from 'react';

// A driver keeps the blue flag badge for this long on air after the last flag shown to them.
const BLUE_FLAG_MS = 15_000;

// How often the table reads the broadcast clock, so a blue flag fades between data frames.
const CLOCK_READ_MS = 250;

// OpenF1 mini-sector codes. 2050 and 2052 are undocumented and, like 0 (no data), render grey.
const MINI_SECTOR_CLASS = {
	2048: 'mini-yellow',
	2049: 'mini-green',
	2051: 'mini-purple',
	2064: 'mini-pit'
};

const NO_CLOCK = () => null;

function cell(value) {
	return value === null || value === undefined ? '' : value;
}

function formatDelta(delta) {
	if (delta === null || delta === undefined) {
		return '';
	}
	return delta > 0 ? `+${delta}` : `${delta}`;
}

/** Position order; a driver the timeline has not placed yet goes last, by car number. */
function byPosition(a, b) {
	const pa = a.position ?? Number.POSITIVE_INFINITY;
	const pb = b.position ?? Number.POSITIVE_INFINITY;
	return pa !== pb ? pa - pb : a.driverNumber - b.driverNumber;
}

/**
 * In a race the gap is the distance to the leader, and the leader's own cell is a dash. In practice
 * and qualifying it is the gap between best laps: a dash for the driver with the fastest lap, empty
 * for a driver with no lap yet.
 */
function gapCellText(row, sessionType, facts) {
	if (sessionType === 'Race') {
		return row.position === 1 ? '—' : cell(row.gapToLeader);
	}
	if (facts?.gapToFastest != null) {
		return facts.gapToFastest;
	}
	return facts?.best != null ? '—' : '';
}

/** The row's last lap is lap `lapNumber - 1`: purple when that lap is the session's best, green
 *  when it is the driver's own best. */
function lastLapClass(row, session, facts) {
	if (row.lapNumber == null || row.lastLap == null) {
		return '';
	}
	const previous = row.lapNumber - 1;
	const best = session?.sessionBest;
	if (best && best.driverNumber === row.driverNumber && best.lapNumber === previous) {
		return 'best-session';
	}
	if (facts?.best && facts.best.lapNumber === previous) {
		return 'best-personal';
	}
	return '';
}

function sectorClass(time, index, session, facts) {
	if (time == null) {
		return '';
	}
	const sessionBest = session?.sessionBestSectors?.find(best => best.sector === index + 1);
	if (sessionBest?.time === time) {
		return 'best-session';
	}
	if (facts?.bestSectors?.[index] === time) {
		return 'best-personal';
	}
	return '';
}

/** Qualifying only. A driver out of an earlier part is eliminated, not in the knockout zone. */
function rowClass(row, session) {
	if (session?.qualifyingPart == null || row.position == null) {
		return undefined;
	}
	if (session.eliminatedFrom != null && row.position >= session.eliminatedFrom) {
		return 'eliminated';
	}
	if (session.knockoutFrom != null && row.position >= session.knockoutFrom) {
		return 'knockout';
	}
	return undefined;
}

/** The broadcast time of the last blue flag shown to each driver, in epoch milliseconds. */
function lastBlueFlags(feed) {
	const last = new Map();
	for (const event of feed) {
		const driver = event.driverNumbers?.[0];
		if (event.kind !== 'BLUE_FLAG' || driver == null) {
			continue;
		}
		const at = Date.parse(event.eventTime);
		if (!(last.get(driver) >= at)) {
			last.set(driver, at);
		}
	}
	return last;
}

/**
 * Reads the broadcast clock on a timer. The clock is a function of wall time, so a render alone
 * does not move it; the timer re-renders the table while the broadcast runs, and a clock that
 * stands still gives the same value and no render.
 */
function useBroadcastNow(clock) {
	const [now, setNow] = useState(clock);
	useEffect(() => {
		const timer = setInterval(() => setNow(clock()), CLOCK_READ_MS);
		return () => clearInterval(timer);
	}, [clock]);
	return now;
}

function MiniSectorCodes({segments}) {
	return (segments ?? []).map((code, index) => (
		<span key={index} className={`mini-sector ${MINI_SECTOR_CLASS[code] ?? 'mini-none'}`}/>
	));
}

function MiniSectors({row}) {
	return [row.segments1, row.segments2, row.segments3].map((segments, sector) => (
		<span key={sector} className="mini-sector-group">
			<MiniSectorCodes segments={segments}/>
		</span>
	));
}

const NO_SECTORS = [null, null, null];

/**
 * The lap the driver is on, sector by sector as the broadcast passes each one. Only a progress of
 * the row's own lap shows: right after a lap ends the row has moved on and the progress still names
 * the lap before, until the next tick.
 */
function LiveSectors({row, progress, session, facts}) {
	const current = progress?.lapNumber === row.lapNumber ? progress : null;
	const sectors = current?.sectors ?? NO_SECTORS;
	return sectors.map((time, index) => (
		<span key={index} className={`live-sector live-s${index + 1} ${sectorClass(time, index, session, facts)}`.trim()}>
			{cell(time)}
			<span className="mini-sector-group"><MiniSectorCodes segments={current?.segments?.[index]}/></span>
		</span>
	));
}

function Badges({row, facts, blueFlag}) {
	return (
		<>
			{row.pitOutLap === true && <span className="badge badge-out">OUT</span>}
			{blueFlag && <span className="badge badge-blue">BLUE</span>}
			{(facts?.penalties ?? []).map((penalty, index) => (
				<span key={index} className="badge badge-penalty" title={penalty.reason}>+{penalty.seconds}s</span>
			))}
			{facts?.underInvestigation === true && <span className="badge badge-investigation">INV</span>}
			{facts?.blackAndWhite === true && <span className="badge badge-black-white">B/W</span>}
		</>
	);
}

/**
 * The timing tower: one row per driver in `position` order, with the last lap, its sectors and
 * mini-sectors, the sectors of the lap in progress, the tyre, pit stops and the marks race control
 * gave.
 *
 * The last lap and its sectors come from the row (lap `lapNumber - 1`). The lap in progress comes
 * from `laps`, one entry per driver: a sector shows once the broadcast has passed its end, with its
 * mini-sectors. The last sector usually shows first in the row of the next lap: in the archive the
 * next lap starts before the sectors add up to the end of the one before.
 *
 * The colours are a choice, not a calculation. The processor sends the best laps and sectors in the
 * session state; the table compares the row's last lap (lap `lapNumber - 1`) and its sectors with
 * them. A mini-sector keeps the colour OpenF1 gave it.
 *
 * The blue flag badge lasts 15 seconds of broadcast time after the last flag to the driver. The
 * time comes from `clock` (the function `useBroadcastClock` returns), not from the wall clock: at
 * 25x, 15 seconds on air pass in 0.6 seconds of wall time. Penalties and investigations stay to the
 * end of the session, since the data never says a penalty was served.
 *
 * Before the start the block is titled "Grid": the first `position` records of a race are the
 * starting grid. `scheduledLaps` is the race distance of the selected session, when serving knows
 * it; without it the lap counter shows the leader's lap alone. The counter stops at the distance:
 * the leader's lap back to the pits after the flag is one lap more (79 of 78 in Monaco 2023).
 *
 * A `null` field renders as an empty cell everywhere except the gap column (see `gapCellText`).
 */
export default function LeaderboardTable({rows, sessionType, stale, session = null, feed = [], laps = [], scheduledLaps = null, clock = NO_CLOCK}) {
	const now = useBroadcastNow(clock);
	const isRace = sessionType === 'Race';
	const ordered = [...rows].sort(byPosition);
	const blueFlags = lastBlueFlags(feed);
	const leaderLap = ordered.find(row => row.position === 1)?.lapNumber;
	const progressByDriver = new Map(laps.map(progress => [progress.driverNumber, progress]));

	const blueFlagOn = driverNumber => {
		const at = blueFlags.get(driverNumber);
		return at !== undefined && now != null && now >= at && now - at < BLUE_FLAG_MS;
	};

	return (
		<div className="tower">
			<div className="tower-header">
				<h2>{session?.phase === 'NOT_STARTED' ? 'Grid' : 'Timing'}</h2>
				{isRace && leaderLap != null && (
					<span className="lap-counter">{scheduledLaps != null ? `LAP ${Math.min(leaderLap, scheduledLaps)}/${scheduledLaps}` : `LAP ${leaderLap}`}</span>
				)}
			</div>
			<table className={stale ? 'leaderboard stale' : 'leaderboard'}>
				<thead>
				<tr>
					<th>Pos</th>
					<th>+/-</th>
					<th>No</th>
					<th>Driver</th>
					<th>Team</th>
					<th>Gap</th>
					{isRace && <th>Interval</th>}
					<th>Lap</th>
					<th>Last lap</th>
					<th>S1</th>
					<th>S2</th>
					<th>S3</th>
					<th>Mini-sectors</th>
					<th>Lap now</th>
					<th>Tyre</th>
					<th>Age</th>
					<th>Pits</th>
					<th/>
				</tr>
				</thead>
				<tbody>
				{ordered.map(row => {
					const facts = session?.drivers?.[row.driverNumber];
					const sectors = [row.sector1, row.sector2, row.sector3];
					return (
						<tr key={row.driverNumber} className={rowClass(row, session)}>
							<td className="position">{cell(row.position)}</td>
							<td className="delta">{formatDelta(row.positionDelta)}</td>
							<td className="number">{row.driverNumber}</td>
							<td className="driver">
								<span className="colour" style={{background: `#${row.teamColour ?? '888888'}`}}/>
								<strong>{cell(row.code)}</strong> {cell(row.fullName)}
							</td>
							<td className="team">{cell(row.teamName)}</td>
							<td className="gap">{gapCellText(row, sessionType, facts)}</td>
							{isRace && <td className="interval">{cell(row.interval)}</td>}
							<td className="lap">{cell(row.lapNumber)}</td>
							<td className={`last-lap ${lastLapClass(row, session, facts)}`.trim()}>{cell(row.lastLap)}</td>
							{sectors.map((time, index) => (
								<td key={index} className={`s${index + 1} ${sectorClass(time, index, session, facts)}`.trim()}>
									{cell(time)}
								</td>
							))}
							<td className="mini-sectors"><MiniSectors row={row}/></td>
							<td className="live-sectors">
								<LiveSectors row={row} progress={progressByDriver.get(row.driverNumber)} session={session} facts={facts}/>
							</td>
							<td className="tyre">{cell(row.tyre)}</td>
							<td className="tyre-age">{cell(row.tyreAge)}</td>
							<td className="pits">{cell(row.pitStops)}</td>
							<td className="badges"><Badges row={row} facts={facts} blueFlag={blueFlagOn(row.driverNumber)}/></td>
						</tr>
					);
				})}
				</tbody>
			</table>
		</div>
	);
}
