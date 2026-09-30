import {describe, it, expect} from 'vitest';
import {fireEvent, render, screen, within} from '@testing-library/react';
import FeedPanel from './FeedPanel.jsx';

const RUN = '2026-09-30T10:00:00.000Z';

function event(overrides = {}) {
	return {
		sessionKey: 9094,
		runId: RUN,
		id: 'e0',
		eventTime: '2023-05-28T13:00:00Z',
		kind: 'OTHER',
		lapNumber: null,
		driverNumbers: [],
		message: null,
		flag: null,
		sector: null,
		position: null,
		recordingUrl: null,
		compound: null,
		tyreAgeAtStart: null,
		...overrides
	};
}

function row(driverNumber, code) {
	return {driverNumber, code, fullName: code, teamColour: '888888'};
}

const ROWS = [row(1, 'VER'), row(11, 'PER'), row(21, 'DEV'), row(27, 'HUL'), row(81, 'PIA')];

// Monaco 2023 race: the first overtake of the race, a pit stop, a penalty and an investigation.
const OVERTAKE = event({
	id: 'overtake', eventTime: '2023-05-28T13:03:19.895Z', kind: 'OVERTAKE',
	driverNumbers: [21, 81], position: 11
});
const PIT_STOP = event({
	id: 'pit', eventTime: '2023-05-28T14:15:42.427Z', kind: 'PIT_STOP', lapNumber: 55,
	driverNumbers: [1], compound: 'INTERMEDIATE', tyreAgeAtStart: 0
});
const INVESTIGATION = event({
	id: 'investigation', eventTime: '2023-05-28T13:08:07Z', kind: 'INVESTIGATION', lapNumber: 2,
	driverNumbers: [27, 2],
	message: 'FIA STEWARDS: TURN 5 INCIDENT INVOLVING CARS 27 (HUL) AND 2 (SAR) UNDER INVESTIGATION - CAUSING A COLLISION'
});
const PENALTY = event({
	id: 'penalty', eventTime: '2023-05-28T13:08:42Z', kind: 'PENALTY', lapNumber: 3,
	driverNumbers: [27],
	message: 'FIA STEWARDS: 5 SECOND TIME PENALTY FOR CAR 27 (HUL) - CAUSING A COLLISION'
});
const YELLOW = event({
	id: 'yellow', eventTime: '2023-05-28T13:10:00Z', kind: 'FLAG', lapNumber: 4, flag: 'YELLOW',
	sector: 7, message: 'YELLOW IN TRACK SECTOR 7'
});
const RADIO = event({
	id: 'radio', eventTime: '2023-05-28T13:12:00Z', kind: 'TEAM_RADIO', driverNumbers: [1],
	recordingUrl: 'https://livetiming.formula1.com/static/radio.mp3'
});

function items() {
	return screen.queryAllByRole('listitem');
}

describe('FeedPanel', () => {
	it('eventsRenderSortedByEventTime', () => {
		render(<FeedPanel feed={[PENALTY, OVERTAKE, YELLOW, INVESTIGATION]} rows={ROWS}/>);
		const times = items().map(item => within(item).getByTestId('feed-time').textContent);
		expect(times).toEqual(['13:10:00', '13:08:42', '13:08:07', '13:03:19']);
	});

	it('overtakeEventShowsThePositionBasedCaption', () => {
		render(<FeedPanel feed={[OVERTAKE]} rows={ROWS}/>);
		expect(items()).toHaveLength(1);
		const [item] = items();
		expect(item.textContent).toContain('DEV overtakes PIA for P11');
		expect(item.textContent).toContain('from position data');
	});

	it('pitStopEventShowsTheLapAndTheNewCompound', () => {
		render(<FeedPanel feed={[PIT_STOP]} rows={ROWS}/>);
		expect(items()).toHaveLength(1);
		const [item] = items();
		expect(item.textContent).toContain('VER pits on lap 55');
		expect(item.textContent).toContain('INTERMEDIATE');
		expect(item.textContent).toContain('age 0');
	});

	it('penaltyAndInvestigationStayVisibleAcrossReRenders', () => {
		const {rerender} = render(<FeedPanel feed={[INVESTIGATION, PENALTY]} rows={ROWS}/>);
		const later = event({
			id: 'late', eventTime: '2023-05-28T14:51:58Z', kind: 'FLAG', flag: 'CHEQUERED',
			message: 'CHEQUERED FLAG'
		});
		rerender(<FeedPanel feed={[INVESTIGATION, PENALTY, OVERTAKE, later]} rows={ROWS}/>);
		expect(screen.queryByText(PENALTY.message)).not.toBeNull();
		expect(screen.queryByText(INVESTIGATION.message)).not.toBeNull();
		expect(items()).toHaveLength(4);
	});

	it('filterByKindHidesOtherKinds', () => {
		render(<FeedPanel feed={[OVERTAKE, PIT_STOP, PENALTY, INVESTIGATION, YELLOW]} rows={ROWS}/>);

		fireEvent.click(screen.getByRole('button', {name: 'Overtakes'}));
		expect(items()).toHaveLength(1);
		expect(items()[0].textContent).toContain('DEV overtakes PIA');

		fireEvent.click(screen.getByRole('button', {name: 'Pit stops'}));
		expect(items()).toHaveLength(1);
		expect(items()[0].textContent).toContain('VER pits on lap 55');

		fireEvent.click(screen.getByRole('button', {name: 'Penalties'}));
		expect(items().map(item => item.textContent).join('|')).toContain('PENALTY');
		expect(items()).toHaveLength(2);

		fireEvent.click(screen.getByRole('button', {name: 'Flags'}));
		expect(items()).toHaveLength(1);
		expect(items()[0].textContent).toContain('YELLOW IN TRACK SECTOR 7');

		fireEvent.click(screen.getByRole('button', {name: 'All'}));
		expect(items()).toHaveLength(5);
	});

	it('teamRadioIsLeftToTheRadioBlock', () => {
		render(<FeedPanel feed={[RADIO, YELLOW]} rows={ROWS}/>);
		expect(screen.queryByText('YELLOW IN TRACK SECTOR 7')).not.toBeNull();
		expect(items()).toHaveLength(1);
		expect(items()[0].textContent).toContain('YELLOW IN TRACK SECTOR 7');
	});

	it('driverWithNoRowIsShownByNumber', () => {
		render(<FeedPanel feed={[OVERTAKE]} rows={[]}/>);
		expect(items()).toHaveLength(1);
		expect(items()[0].textContent).toContain('#21 overtakes #81 for P11');
	});

	it('neverRendersNullOrUndefinedText', () => {
		const bare = [
			event({id: 'a', kind: 'OVERTAKE', driverNumbers: []}),
			event({id: 'b', kind: 'PIT_STOP', driverNumbers: [44]}),
			event({id: 'c', kind: 'FLAG'}),
			event({id: 'd', kind: 'SESSION'})
		];
		const {container} = render(<FeedPanel feed={bare} rows={undefined}/>);
		expect(items()).toHaveLength(4);
		expect(container.textContent).not.toMatch(/null|undefined|NaN/);
	});
});
