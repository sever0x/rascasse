import {useEffect, useId, useMemo, useRef, useState} from 'react';

// The short mark of a session on its line of the list. The name goes first: OpenF1 gives a sprint the
// type `Race` and a sprint qualifying the type `Qualifying`.
const NAME_TAG = {Sprint: 'S', 'Sprint Qualifying': 'SQ'};
const TYPE_TAG = {Race: 'R', Qualifying: 'Q', Practice: 'P'};

function typeTag(session) {
	return NAME_TAG[session.sessionName] ?? TYPE_TAG[session.sessionType] ?? (session.sessionType ?? '?').slice(0, 1).toUpperCase();
}

/** `Spain · Madring`, or `Singapore` alone. A country can hold several meetings in one year. */
function meetingOf(session) {
	return [...new Set([session.country, session.circuit])].filter(part => part != null).join(' · ');
}

/** Latest year first, latest start first inside it, a start that does not parse at the end of its year. */
function byNewest(left, right) {
	const start = session => Date.parse(session.dateStart) || 0;
	return (right.year ?? 0) - (left.year ?? 0) || start(right) - start(left);
}

/** `27 May`, the day of the session start in UTC, or nothing for a date that does not parse. */
function dayOf(session) {
	const millis = Date.parse(session.dateStart);
	if (Number.isNaN(millis)) {
		return '';
	}
	return new Date(millis).toLocaleDateString('en-GB', {day: 'numeric', month: 'short', timeZone: 'UTC'});
}

function matches(session, words) {
	const text = `${session.year} ${session.country} ${session.circuit ?? ''} ${session.sessionName}`.toLowerCase();
	return words.every(word => text.includes(word));
}

/**
 * The sessions grouped by meeting, each meeting where it first appears. `index` numbers the
 * sessions in the order the list shows them, which is the order the arrow keys walk.
 */
function groupByMeeting(sessions) {
	const groups = new Map();
	for (const session of sessions) {
		const key = `${session.year} ${meetingOf(session)}`;
		if (!groups.has(key)) {
			groups.set(key, []);
		}
		groups.get(key).push(session);
	}
	let index = 0;
	return [...groups].map(([key, members]) => ({
		key,
		year: members[0].year,
		meeting: meetingOf(members[0]),
		entries: members.map(session => ({session, index: index++}))
	}));
}

/**
 * Picks a session of the archive. Sessions come from the archive index, so the list is there before
 * any broadcast has run.
 *
 * A button opens a list of the sessions, newest first, grouped by meeting under a heading for each
 * year, with a filter field on top. The filter
 * keeps the sessions whose year, country, circuit and name hold every word typed. The arrow keys move
 * through what the filter keeps, Enter picks, Escape closes; a click outside closes too.
 *
 * The effect checks `response.ok` because a failed GET still answers with a body that parses.
 * Spring's default error body is a JSON object, so `response.json()` succeeds and `.catch` never
 * runs; without the status check the object would reach the state and the render would throw on
 * `.filter`. The `Array.isArray` guard is the second half of the same protection.
 *
 * The `cancelled` flag drops an answer that arrives after the cleanup. `StrictMode` fires the
 * effect twice in dev, so the flag also keeps the first run from writing state after its teardown.
 *
 * Reports the whole selected session, not just its key, so the caller has `sessionType` without a
 * second lookup.
 */
export default function SessionPicker({session, onChange}) {
	const [sessions, setSessions] = useState([]);
	const [failed, setFailed] = useState(false);
	const [open, setOpen] = useState(false);
	const [query, setQuery] = useState('');
	const [active, setActive] = useState(0);
	const rootRef = useRef(null);
	const buttonRef = useRef(null);
	const baseId = useId();

	useEffect(() => {
		let cancelled = false;

		const load = async () => {
			try {
				const response = await fetch('/api/sessions');
				if (!response.ok) {
					throw new Error(`HTTP ${response.status}`);
				}
				const body = await response.json();
				if (!cancelled) {
					setSessions(body);
					setFailed(false);
				}
			} catch {
				if (!cancelled) {
					setSessions([]);
					setFailed(true);
				}
			}
		};

		load();
		return () => {
			cancelled = true;
		};
	}, []);

	useEffect(() => {
		if (!open) {
			return undefined;
		}
		const onPointerDown = event => {
			if (!rootRef.current?.contains(event.target)) {
				setOpen(false);
				setQuery('');
			}
		};
		document.addEventListener('pointerdown', onPointerDown);
		return () => document.removeEventListener('pointerdown', onPointerDown);
	}, [open]);

	const options = useMemo(() => (Array.isArray(sessions) ? [...sessions].sort(byNewest) : []), [sessions]);
	const shown = useMemo(() => {
		const words = query.toLowerCase().split(/\s+/).filter(Boolean);
		return options.filter(candidate => matches(candidate, words));
	}, [options, query]);
	const groups = groupByMeeting(shown);
	const ordered = groups.flatMap(group => group.entries.map(entry => entry.session));
	const optionId = index => `${baseId}-option-${index}`;
	const activeIndex = Math.min(active, shown.length - 1);

	useEffect(() => {
		if (open && activeIndex >= 0) {
			document.getElementById(optionId(activeIndex))?.scrollIntoView?.({block: 'nearest'});
		}
	});

	const openList = () => {
		const selected = ordered.findIndex(candidate => candidate.sessionKey === session?.sessionKey);
		setActive(Math.max(selected, 0));
		setOpen(true);
	};

	const close = () => {
		setOpen(false);
		setQuery('');
		buttonRef.current?.focus();
	};

	const pick = candidate => {
		onChange(candidate);
		close();
	};

	const onKeyDown = event => {
		const moves = {ArrowDown: 1, ArrowUp: -1, PageDown: 8, PageUp: -8};
		if (event.key in moves) {
			event.preventDefault();
			setActive(Math.min(Math.max(activeIndex + moves[event.key], 0), shown.length - 1));
		} else if (event.key === 'Home' && event.ctrlKey) {
			setActive(0);
		} else if (event.key === 'End' && event.ctrlKey) {
			setActive(shown.length - 1);
		} else if (event.key === 'Enter') {
			event.preventDefault();
			if (activeIndex >= 0) {
				pick(ordered[activeIndex]);
			}
		} else if (event.key === 'Escape' || event.key === 'Tab') {
			close();
		}
	};

	return (
		<div className="picker" ref={rootRef}>
			<button
				type="button"
				ref={buttonRef}
				className="picker-button"
				aria-haspopup="listbox"
				aria-expanded={open}
				onClick={() => (open ? close() : openList())}
			>
				{session ? (
					<span className="picker-value">
						<span className={`type-tag type-${typeTag(session).toLowerCase()}`}>{typeTag(session)}</span>
						<span className="picker-meeting">{session.country}</span>
						<span className="picker-session">{session.sessionName}</span>
						<span className="picker-year">{session.year}</span>
					</span>
				) : (
					<span className="picker-placeholder">Select a session</span>
				)}
				<span className="picker-chevron" aria-hidden="true"/>
			</button>
			{open && (
				<div className="picker-panel">
					<input
						type="search"
						className="picker-filter"
						placeholder="Filter: year, country, session"
						aria-label="Filter sessions"
						role="combobox"
						aria-expanded="true"
						aria-controls={`${baseId}-list`}
						aria-activedescendant={activeIndex >= 0 ? optionId(activeIndex) : undefined}
						value={query}
						autoFocus
						onChange={event => {
							setQuery(event.target.value);
							setActive(0);
						}}
						onKeyDown={onKeyDown}
					/>
					<div className="picker-list" id={`${baseId}-list`} role="listbox" aria-label="Sessions">
						{groups.map((group, groupIndex) => (
							<div key={group.key} role="group" aria-labelledby={`${baseId}-year-${group.year} ${baseId}-group-${groupIndex}`} className="picker-group">
								{group.year !== groups[groupIndex - 1]?.year && (
									<div className="picker-year-label" id={`${baseId}-year-${group.year}`}>{group.year}</div>
								)}
								<div className="picker-group-label" id={`${baseId}-group-${groupIndex}`}>{group.meeting}</div>
								{group.entries.map(({session: candidate, index: own}) => {
									const selected = candidate.sessionKey === session?.sessionKey;
									const tag = typeTag(candidate);
									return (
										<div
											key={candidate.sessionKey}
											id={optionId(own)}
											role="option"
											aria-selected={selected}
											className={['picker-option', own === activeIndex && 'is-active', selected && 'is-selected'].filter(Boolean).join(' ')}
											onPointerDown={event => event.preventDefault()}
											onPointerEnter={() => setActive(own)}
											onClick={() => pick(candidate)}
										>
											<span className={`type-tag type-${tag.toLowerCase()}`}>{tag}</span>
											<span className="picker-option-name">{candidate.sessionName}</span>
											<span className="picker-option-day">{dayOf(candidate)}</span>
										</div>
									);
								})}
							</div>
						))}
						{shown.length === 0 && (
							<div className="picker-empty">
								{failed ? 'The session list did not load' : options.length === 0 ? 'No sessions in the archive' : 'No session matches'}
							</div>
						)}
					</div>
				</div>
			)}
		</div>
	);
}
