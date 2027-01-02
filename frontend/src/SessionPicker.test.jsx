import {describe, it, expect, vi, beforeEach} from 'vitest';
import {fireEvent, render, screen, within} from '@testing-library/react';
import SessionPicker from './SessionPicker.jsx';

function summary(sessionKey, country, sessionName, sessionType, dateStart, circuit = `${country} circuit`) {
	const year = Number(dateStart.slice(0, 4));
	return {sessionKey, year, country, circuit, sessionName, sessionType, dateStart, dateEnd: dateStart};
}

const SESSIONS = [
	summary(9087, 'Monaco', 'Practice 1', 'Practice', '2023-05-26T11:30:00Z'),
	summary(9090, 'Monaco', 'Qualifying', 'Qualifying', '2023-05-27T14:00:00Z'),
	summary(9094, 'Monaco', 'Race', 'Race', '2023-05-28T13:00:00Z'),
	summary(9102, 'Spain', 'Race', 'Race', '2023-06-04T13:00:00Z')
];

function answer(body, ok = true) {
	globalThis.fetch = vi.fn().mockResolvedValue({ok, status: ok ? 200 : 500, json: async () => body});
}

const open = () => fireEvent.click(screen.getByRole('button', {name: /select a session|monaco|spain/i}));
const options = () => screen.queryAllByRole('option');
const filter = () => screen.getByRole('combobox', {name: 'Filter sessions'});

describe('SessionPicker', () => {
	beforeEach(() => {
		answer(SESSIONS);
	});

	it('listsTheSessionsGroupedByMeeting', async () => {
		render(<SessionPicker session={null} onChange={() => {}}/>);
		await screen.findByRole('button', {name: /select a session/i});
		await vi.waitFor(() => expect(globalThis.fetch).toHaveBeenCalled());

		open();

		await vi.waitFor(() => expect(options()).toHaveLength(4));
		const monaco = screen.getByRole('group', {name: '2023 Monaco · Monaco circuit'});
		expect(within(monaco).getAllByRole('option').map(option => option.textContent)).toEqual([
			'RRace28 May', 'QQualifying27 May', 'PPractice 126 May'
		]);
		expect(screen.getByRole('group', {name: '2023 Spain · Spain circuit'})).not.toBeNull();
	});

	// OpenF1 gives a sprint the type of a race and a sprint qualifying the type of a qualifying.
	it('tagsSprintAsSAndSprintQualifyingAsSQ', async () => {
		answer([
			summary(11383, 'Singapore', 'Sprint', 'Race', '2026-10-10T09:00:00Z'),
			summary(11379, 'Singapore', 'Sprint Qualifying', 'Qualifying', '2026-10-09T12:30:00Z'),
			summary(11384, 'Singapore', 'Qualifying', 'Qualifying', '2026-10-10T13:00:00Z'),
			summary(11388, 'Singapore', 'Race', 'Race', '2026-10-11T12:00:00Z')
		]);
		render(<SessionPicker session={null} onChange={() => {}}/>);
		open();
		await vi.waitFor(() => expect(options()).toHaveLength(4));

		const tags = options().map(option => {
			const tag = option.querySelector('.type-tag');
			return [option.querySelector('.picker-option-name').textContent, tag.textContent, tag.className];
		});

		expect(tags).toEqual([
			['Race', 'R', 'type-tag type-r'],
			['Qualifying', 'Q', 'type-tag type-q'],
			['Sprint', 'S', 'type-tag type-s'],
			['Sprint Qualifying', 'SQ', 'type-tag type-sq']
		]);
	});

	it('listsNewestFirstWithYearHeadings', async () => {
		answer([
			...SESSIONS,
			summary(11299, 'Monaco', 'Race', 'Race', '2026-06-07T13:00:00Z'),
			summary(11731, 'Bahrain', 'Race', 'Race', '2026-10-04T07:00:00Z')
		]);
		const {container} = render(<SessionPicker session={null} onChange={() => {}}/>);
		open();
		await vi.waitFor(() => expect(options()).toHaveLength(6));

		const lines = [...container.querySelectorAll('.picker-year-label, .picker-group-label, .picker-option')]
			.map(line => line.textContent);

		expect(lines).toEqual([
			'2026',
			'Bahrain · Bahrain circuit', 'RRace4 Oct',
			'Monaco · Monaco circuit', 'RRace7 Jun',
			'2023',
			'Spain · Spain circuit', 'RRace4 Jun',
			'Monaco · Monaco circuit', 'RRace28 May', 'QQualifying27 May', 'PPractice 126 May'
		]);

		// The filter hides the first meeting of each year: the heading moves to the next one.
		fireEvent.change(filter(), {target: {value: 'monaco race'}});

		expect(screen.getByRole('group', {name: '2026 Monaco · Monaco circuit'})).not.toBeNull();
		expect(screen.getByRole('group', {name: '2023 Monaco · Monaco circuit'})).not.toBeNull();
	});

	it('aCircuitNamedAsItsCountryIsWrittenOnce', async () => {
		answer([summary(11388, 'Singapore', 'Race', 'Race', '2026-10-11T12:00:00Z', 'Singapore')]);
		render(<SessionPicker session={null} onChange={() => {}}/>);
		open();
		await vi.waitFor(() => expect(options()).toHaveLength(1));

		expect(screen.getByRole('group', {name: '2026 Singapore'})).not.toBeNull();
	});

	// Spain holds two races in 2026, the United States three.
	it('twoMeetingsOfOneCountryAndYearStayApart', async () => {
		answer([
			summary(11307, 'Spain', 'Race', 'Race', '2026-06-14T13:00:00Z', 'Catalunya'),
			summary(11315, 'Austria', 'Race', 'Race', '2026-06-28T13:00:00Z', 'Spielberg'),
			summary(11369, 'Spain', 'Race', 'Race', '2026-09-13T13:00:00Z', 'Madring')
		]);
		render(<SessionPicker session={null} onChange={() => {}}/>);
		open();
		await vi.waitFor(() => expect(options()).toHaveLength(3));

		expect(screen.getAllByRole('group').map(group => group.querySelector('.picker-group-label').textContent))
			.toEqual(['Spain · Madring', 'Austria · Spielberg', 'Spain · Catalunya']);
	});

	it('aSessionWithNoReadableDateGoesLastInItsYear', async () => {
		answer([{...summary(1, 'Nowhere', 'Race', 'Race', '2026-01-01'), dateStart: null}, ...SESSIONS,
			summary(11299, 'Monaco', 'Race', 'Race', '2026-06-07T13:00:00Z')]);
		const {container} = render(<SessionPicker session={null} onChange={() => {}}/>);
		open();
		await vi.waitFor(() => expect(options()).toHaveLength(6));

		expect(options()[1].textContent).toBe('RRace');
		expect([...container.querySelectorAll('.picker-year-label')].map(label => label.textContent)).toEqual(['2026', '2023']);
	});

	it('clickingAnOptionReportsTheWholeSessionAndCloses', async () => {
		const onChange = vi.fn();
		render(<SessionPicker session={null} onChange={onChange}/>);
		open();
		await vi.waitFor(() => expect(options()).toHaveLength(4));

		fireEvent.click(screen.getByRole('option', {name: /Qualifying/}));

		expect(onChange).toHaveBeenCalledWith(SESSIONS[1]);
		expect(screen.queryByRole('listbox')).toBeNull();
	});

	it('theFilterKeepsSessionsHoldingEveryWord', async () => {
		render(<SessionPicker session={null} onChange={() => {}}/>);
		open();
		await vi.waitFor(() => expect(options()).toHaveLength(4));

		fireEvent.change(filter(), {target: {value: 'race mon'}});

		expect(options().map(option => option.textContent)).toEqual(['RRace28 May']);

		fireEvent.change(filter(), {target: {value: 'silverstone'}});

		expect(options()).toHaveLength(0);
		expect(screen.queryByText('No session matches')).not.toBeNull();
	});

	it('arrowKeysAndEnterPick', async () => {
		const onChange = vi.fn();
		render(<SessionPicker session={null} onChange={onChange}/>);
		open();
		await vi.waitFor(() => expect(options()).toHaveLength(4));

		fireEvent.keyDown(filter(), {key: 'ArrowDown'});
		fireEvent.keyDown(filter(), {key: 'ArrowDown'});
		fireEvent.keyDown(filter(), {key: 'ArrowUp'});
		expect(filter().getAttribute('aria-activedescendant')).toBe(options()[1].id);
		fireEvent.keyDown(filter(), {key: 'Enter'});

		expect(onChange).toHaveBeenCalledWith(SESSIONS[2]);
	});

	it('escapeClosesWithoutPicking', async () => {
		const onChange = vi.fn();
		render(<SessionPicker session={null} onChange={onChange}/>);
		open();
		await vi.waitFor(() => expect(options()).toHaveLength(4));

		fireEvent.keyDown(filter(), {key: 'Escape'});

		expect(screen.queryByRole('listbox')).toBeNull();
		expect(onChange).not.toHaveBeenCalled();
	});

	it('theButtonShowsTheSelectedSessionAndTheListMarksIt', async () => {
		render(<SessionPicker session={SESSIONS[2]} onChange={() => {}}/>);

		const button = screen.getByRole('button', {name: /monaco/i});
		expect(button.textContent).toContain('Race');
		open();
		await vi.waitFor(() => expect(options()).toHaveLength(4));

		expect(screen.getByRole('option', {selected: true}).textContent).toContain('Race');
	});

	it('aFailedRequestGivesAnEmptyListNotACrash', async () => {
		answer({status: 500, error: 'Internal Server Error'}, false);
		render(<SessionPicker session={null} onChange={() => {}}/>);
		open();

		await vi.waitFor(() => expect(screen.queryByText('The session list did not load')).not.toBeNull());
		expect(options()).toHaveLength(0);
	});

	it('anErrorBodyWithOkStatusIsNotTakenForAList', async () => {
		answer({error: 'oops'});
		render(<SessionPicker session={null} onChange={() => {}}/>);
		open();

		await vi.waitFor(() => expect(globalThis.fetch).toHaveBeenCalled());
		expect(options()).toHaveLength(0);
		expect(screen.queryByText('No sessions in the archive')).not.toBeNull();
	});
});
