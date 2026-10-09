import {useEffect, useLayoutEffect, useRef, useState} from 'react';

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

// The letter on the tyre mark of each compound OpenF1 names.
const TYRE_LETTER = {SOFT: 'S', MEDIUM: 'M', HARD: 'H', INTERMEDIATE: 'I', WET: 'W'};

// The tower shows the driver's name from this width up, and the team from the second.
const NAME_FROM_PX = 1000;
const TEAM_FROM_PX = 1350;

// A mini-sector mark is this wide, with this gap to the next; see `.mini-sector` in the stylesheet.
const MINI_PX = 5;
const MINI_GAP_PX = 1;

// How long a row takes to slide to its new place when the order changes.
const REORDER_MS = 450;

function cell(value) {
	return value === null || value === undefined ? '' : value;
}

function formatDelta(delta) {
	if (delta === null || delta === undefined) {
		return '';
	}
	return delta > 0 ? `+${delta}` : `${delta}`;
}

function deltaClass(delta) {
	if (delta > 0) {
		return 'delta delta-up';
	}
	return delta < 0 ? 'delta delta-down' : 'delta';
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

/**
 * The width of the element `ref` points at, kept up to date by a `ResizeObserver`. Zero until the
 * first measure, and always zero where there is no layout (the test DOM).
 */
function useWidth(ref) {
	const [width, setWidth] = useState(0);
	useEffect(() => {
		const element = ref.current;
		if (element === null || typeof ResizeObserver !== 'function') {
			return undefined;
		}
		const observer = new ResizeObserver(entries => setWidth(Math.round(entries[0].contentRect.width)));
		observer.observe(element);
		return () => observer.disconnect();
	}, [ref]);
	return width;
}

/**
 * Slides each row from where it was to where it is now, when the order changes. The browser moves
 * the rows (Web Animations), not React state, so a frame that comes during the slide changes nothing.
 * Returns the ref callback for the row of a key.
 */
function useRowSlide(order) {
	const rows = useRef(new Map());
	const tops = useRef(new Map());
	useLayoutEffect(() => {
		const still = typeof window.matchMedia === 'function' && window.matchMedia('(prefers-reduced-motion: reduce)').matches;
		const next = new Map();
		for (const [key, element] of rows.current) {
			const top = element.offsetTop;
			const before = tops.current.get(key);
			next.set(key, top);
			if (!still && before !== undefined && before !== top && typeof element.animate === 'function') {
				element.animate(
					[{transform: `translateY(${before - top}px)`}, {transform: 'translateY(0)'}],
					{duration: REORDER_MS, easing: 'cubic-bezier(0.2, 0.8, 0.2, 1)'}
				);
			}
		}
		tops.current = next;
	}, [order]);
	return key => element => {
		if (element === null) {
			rows.current.delete(key);
		} else {
			rows.current.set(key, element);
		}
	};
}

/** The most mini-sectors any row or lap in progress has in each sector, so the column fits them all. */
function miniSectorCounts(rows, laps) {
	const counts = [0, 0, 0];
	const count = (index, segments) => {
		counts[index] = Math.max(counts[index], Array.isArray(segments) ? segments.length : 0);
	};
	for (const row of rows) {
		[row.segments1, row.segments2, row.segments3].forEach((segments, index) => count(index, segments));
	}
	for (const progress of laps) {
		(progress.segments ?? []).slice(0, 3).forEach((segments, index) => count(index, segments));
	}
	return counts;
}

// Each group holds at least four marks' worth of room, so the column does not grow as the first
// laps bring their mini-sectors in.
function miniSectorsWidth(counts) {
	const groups = counts.map(count => Math.max(count, 4) * (MINI_PX + MINI_GAP_PX));
	return groups.reduce((total, width) => total + width, 0) + 2 * 6 + 16;
}

function TyreMark({tyre}) {
	if (tyre == null) {
		return null;
	}
	const compound = String(tyre).toUpperCase();
	return (
		<span className={`tyre-mark tyre-${compound.toLowerCase()}`} title={compound} aria-label={compound}>
			{TYRE_LETTER[compound] ?? compound.slice(0, 1)}
		</span>
	);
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
	const towerRef = useRef(null);
	const width = useWidth(towerRef);
	const isRace = sessionType === 'Race';
	const ordered = [...rows].sort(byPosition);
	const slideRef = useRowSlide(ordered.map(row => row.driverNumber).join(','));
	const blueFlags = lastBlueFlags(feed);
	const leaderLap = ordered.find(row => row.position === 1)?.lapNumber;
	const progressByDriver = new Map(laps.map(progress => [progress.driverNumber, progress]));
	const showName = width === 0 || width >= NAME_FROM_PX;
	const showTeam = width === 0 || width >= TEAM_FROM_PX;
	const grid = session?.phase === 'NOT_STARTED';

	// Every column has a fixed width, so a time that changes or a badge that comes never moves a
	// border or wraps a row. The badges take what is left. Position and driver stay in view while the
	// rest scrolls sideways.
	const columns = [
		{key: 'position', label: 'Pos', width: 44, sticky: 'sticky-pos'},
		{key: 'driver', label: 'Driver', width: showName ? 206 : 96, sticky: 'sticky-driver'},
		{key: 'delta', label: '+/-', width: 44},
		showTeam && {key: 'team', label: 'Team', width: 140},
		{key: 'gap', label: 'Gap', width: 86},
		isRace && {key: 'interval', label: 'Interval', width: 84},
		{key: 'lap', label: 'Lap', width: 46},
		{key: 'last-lap', label: 'Last lap', width: 88},
		{key: 's1', label: 'S1', width: 66},
		{key: 's2', label: 'S2', width: 66},
		{key: 's3', label: 'S3', width: 66},
		{key: 'mini-sectors', label: 'Mini-sectors', width: miniSectorsWidth(miniSectorCounts(rows, laps))},
		{key: 'live-sectors', label: 'Lap now', width: 184},
		{key: 'tyre', label: 'Tyre', width: 48},
		{key: 'tyre-age', label: 'Age', width: 44},
		{key: 'pits', label: 'Pits', width: 44},
		{key: 'badges', label: '', width: null}
	].filter(Boolean);
	const minWidth = columns.reduce((total, column) => total + (column.width ?? 120), 0);

	const blueFlagOn = driverNumber => {
		const at = blueFlags.get(driverNumber);
		return at !== undefined && now != null && now >= at && now - at < BLUE_FLAG_MS;
	};

	const cellsOf = (row, facts) => {
		const sectors = [row.sector1, row.sector2, row.sector3];
		return {
			position: <td key="position" className="position sticky-pos">{cell(row.position)}</td>,
			driver: (
				<td key="driver" className="driver sticky-driver">
					<span className="colour" style={{background: `#${row.teamColour ?? '888888'}`}}/>
					<span className="driver-number">{row.driverNumber}</span>
					<strong>{cell(row.code)}</strong>
					{showName && <span className="driver-name">{cell(row.fullName)}</span>}
				</td>
			),
			delta: <td key="delta" className={deltaClass(row.positionDelta)}>{formatDelta(row.positionDelta)}</td>,
			team: <td key="team" className="team">{cell(row.teamName)}</td>,
			gap: <td key="gap" className="gap">{gapCellText(row, sessionType, facts)}</td>,
			interval: <td key="interval" className="interval">{cell(row.interval)}</td>,
			lap: <td key="lap" className="lap">{cell(row.lapNumber)}</td>,
			'last-lap': <td key="last-lap" className={`last-lap ${lastLapClass(row, session, facts)}`.trim()}>{cell(row.lastLap)}</td>,
			...Object.fromEntries(sectors.map((time, index) => [`s${index + 1}`, (
				<td key={`s${index + 1}`} className={`s${index + 1} ${sectorClass(time, index, session, facts)}`.trim()}>
					{cell(time)}
				</td>
			)])),
			'mini-sectors': <td key="mini-sectors" className="mini-sectors"><MiniSectors row={row}/></td>,
			'live-sectors': (
				<td key="live-sectors" className="live-sectors">
					<LiveSectors row={row} progress={progressByDriver.get(row.driverNumber)} session={session} facts={facts}/>
				</td>
			),
			tyre: <td key="tyre" className="tyre"><TyreMark tyre={row.tyre}/></td>,
			'tyre-age': <td key="tyre-age" className="tyre-age">{cell(row.tyreAge)}</td>,
			pits: <td key="pits" className="pits">{cell(row.pitStops)}</td>,
			badges: <td key="badges" className="badges"><Badges row={row} facts={facts} blueFlag={blueFlagOn(row.driverNumber)}/></td>
		};
	};

	return (
		<div className="tower" ref={towerRef}>
			<div className="tower-header">
				<h3 className={grid ? 'tower-mode is-grid' : 'tower-mode'}>{grid ? 'Grid' : 'Timing'}</h3>
				{isRace && leaderLap != null && (
					<span className="lap-counter">{scheduledLaps != null ? `LAP ${Math.min(leaderLap, scheduledLaps)}/${scheduledLaps}` : `LAP ${leaderLap}`}</span>
				)}
			</div>
			<div className="tower-scroll">
				<table className={stale ? 'leaderboard stale' : 'leaderboard'} style={{minWidth}}>
					<colgroup>
						{columns.map(column => <col key={column.key} style={column.width ? {width: column.width} : undefined}/>)}
					</colgroup>
					<thead>
					<tr>
						{columns.map(column => (
							<th key={column.key} scope="col" className={[`col-${column.key}`, column.sticky].filter(Boolean).join(' ')}>
								{column.label}
							</th>
						))}
					</tr>
					</thead>
					<tbody>
					{ordered.map(row => {
						const cells = cellsOf(row, session?.drivers?.[row.driverNumber]);
						return (
							<tr key={row.driverNumber} ref={slideRef(row.driverNumber)} className={rowClass(row, session)}>
								{columns.map(column => cells[column.key])}
							</tr>
						);
					})}
					</tbody>
				</table>
			</div>
		</div>
	);
}
