import {describe, it, expect, vi, beforeEach} from 'vitest';
import {fireEvent, render, screen, within} from '@testing-library/react';
import SessionPicker from './SessionPicker.jsx';

function summary(sessionKey, country, sessionName, sessionType, dateStart) {
	return {sessionKey, year: 2023, country, circuit: `${country} circuit`, sessionName, sessionType, dateStart, dateEnd: dateStart};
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
		const monaco = screen.getByRole('group', {name: '2023 Monaco'});
		expect(within(monaco).getAllByRole('option').map(option => option.textContent)).toEqual([
			'PPractice 126 May', 'QQualifying27 May', 'RRace28 May'
		]);
		expect(screen.getByRole('group', {name: '2023 Spain'})).not.toBeNull();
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

		expect(onChange).toHaveBeenCalledWith(SESSIONS[1]);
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
