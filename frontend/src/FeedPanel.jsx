import {useMemo, useState} from 'react';

// Each filter names the kinds it shows; `null` shows every kind the panel lists. A lap deleted by
// the stewards sits with the penalties: both are their decisions about one driver.
const FILTERS = [
	{label: 'All', kinds: null},
	{label: 'Flags', kinds: new Set(['FLAG', 'BLUE_FLAG', 'BLACK_AND_WHITE', 'SAFETY_CAR'])},
	{label: 'Penalties', kinds: new Set(['PENALTY', 'INVESTIGATION', 'LAP_DELETED'])},
	{label: 'Overtakes', kinds: new Set(['OVERTAKE'])},
	{label: 'Pit stops', kinds: new Set(['PIT_STOP'])}
];

// Team radio has its own block with a player; a clip here would only be a line without sound.
const LEFT_TO_OTHER_BLOCKS = new Set(['TEAM_RADIO']);

/** `HH:MM:SS` of the event in UTC, the zone every OpenF1 time is in. */
function clockOf(eventTime) {
	const millis = Date.parse(eventTime);
	return Number.isNaN(millis) ? '' : new Date(millis).toISOString().slice(11, 19);
}

function driverLabel(codes, driverNumber) {
	if (driverNumber === null || driverNumber === undefined) {
		return '?';
	}
	return codes.get(driverNumber) ?? `#${driverNumber}`;
}

function overtakeText(event, codes) {
	const [overtaking, overtaken] = event.driverNumbers ?? [];
	const place = event.position === null || event.position === undefined ? '' : ` for P${event.position}`;
	return `${driverLabel(codes, overtaking)} overtakes ${driverLabel(codes, overtaken)}${place}`;
}

function pitStopText(event, codes) {
	const driver = driverLabel(codes, (event.driverNumbers ?? [])[0]);
	const lap = event.lapNumber === null || event.lapNumber === undefined ? '' : ` on lap ${event.lapNumber}`;
	const tyre = event.compound ?? '';
	const age = event.tyreAgeAtStart === null || event.tyreAgeAtStart === undefined
		? ''
		: `, age ${event.tyreAgeAtStart}`;
	return `${driver} pits${lap} · ${tyre}${age}`;
}

function FeedText({event, codes}) {
	switch (event.kind) {
		case 'OVERTAKE':
			return (
				<>
					{overtakeText(event, codes)} <small className="feed-caption">from position data</small>
				</>
			);
		case 'PIT_STOP':
			return pitStopText(event, codes);
		default:
			return event.message ?? event.flag ?? event.kind ?? '';
	}
}

/**
 * The session feed: race control messages, overtakes and pit stops, newest first, with a filter by
 * kind. Team radio is left out; the radio block lists the clips.
 *
 * An event never leaves the list once it came, so a penalty or an investigation stays in the feed to
 * the end of the session. Overtakes are OpenF1's reconstruction from the position data, not an
 * announcement of the broadcast, and every overtake says so.
 *
 * A pit stop's lap is the lap the driver came in on; the new tyre is on the car from the lap after.
 * A driver is shown by the code from `rows`, or by number while the roster has not come yet.
 */
export default function FeedPanel({feed, rows}) {
	const [filter, setFilter] = useState(FILTERS[0]);

	const codes = useMemo(
		() => new Map((rows ?? []).filter(row => row.code).map(row => [row.driverNumber, row.code])),
		[rows]
	);

	// The hook hands the feed oldest first; the copy is sorted here, so the panel does not depend on
	// it. A stable sort keeps the arrival order of events in the same second, and the reverse puts the
	// newest on top.
	const newestFirst = useMemo(
		() => (feed ?? [])
			.filter(event => !LEFT_TO_OTHER_BLOCKS.has(event.kind))
			.sort((a, b) => Date.parse(a.eventTime) - Date.parse(b.eventTime))
			.reverse(),
		[feed]
	);

	const shown = filter.kinds === null
		? newestFirst
		: newestFirst.filter(event => filter.kinds.has(event.kind));

	return (
		<section className="feed-panel">
			<div className="feed-filters" role="group" aria-label="Filter the feed">
				{FILTERS.map(option => (
					<button
						key={option.label}
						type="button"
						className="chip"
						aria-pressed={option === filter}
						onClick={() => setFilter(option)}
					>
						{option.label}
					</button>
				))}
			</div>
			<ol className="feed">
				{shown.map(event => (
					<li key={event.id} className={`feed-item feed-${String(event.kind).toLowerCase()}`}>
						<span className="feed-time" data-testid="feed-time">{clockOf(event.eventTime)}</span>
						<span className="feed-lap">
							{event.lapNumber === null || event.lapNumber === undefined ? '' : `L${event.lapNumber}`}
						</span>
						<span className="feed-text"><FeedText event={event} codes={codes}/></span>
					</li>
				))}
			</ol>
			{shown.length === 0 && <p className="empty-note">{newestFirst.length === 0 ? 'No messages yet' : 'Nothing of this kind yet'}</p>}
		</section>
	);
}
