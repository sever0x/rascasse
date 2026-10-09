import {describe, it, expect} from 'vitest';
import {render, screen, within} from '@testing-library/react';
import ResultsPanel from './ResultsPanel.jsx';

const RUN = '2026-09-30T10:00:00.000Z';

function row(driverNumber, code) {
	return {driverNumber, code, fullName: code, teamColour: '888888'};
}

const ROWS = [row(1, 'VER'), row(14, 'ALO'), row(18, 'STR'), row(20, 'MAG'), row(44, 'HAM')];

function result(overrides = {}) {
	return {
		position: null, driverNumber: 0, laps: null, time: null, gap: null, points: null,
		q1: null, q2: null, q3: null, status: 'CLASSIFIED', ...overrides
	};
}

// Monaco 2023 race, as `session.results` carries it once the broadcast has finished.
const RACE_RESULTS = {
	sessionKey: 9094, runId: RUN, version: 50, eventTime: '2023-05-28T14:57:10.585Z',
	classification: [
		result({position: 1, driverNumber: 1, laps: 78, time: '1:48:51.980', points: 25}),
		result({position: 2, driverNumber: 14, laps: 78, gap: '+27.921', points: 18}),
		result({position: 19, driverNumber: 20, laps: 70, status: 'DNF'}),
		result({position: null, driverNumber: 18, laps: 52, status: 'DNF'})
	],
	grid: [],
	drivers: [
		{driverNumber: 1, position: 1, positionStart: 1, points: 144, pointsStart: 119},
		{driverNumber: 14, position: 3, positionStart: 3, points: 93, pointsStart: 75}
	],
	teams: [{teamName: 'Red Bull Racing', position: 1, positionStart: 1, points: 249, pointsStart: 224}]
};

const STANDINGS_BEFORE = {
	drivers: [{driverNumber: 1, position: 1, points: 119}, {driverNumber: 14, position: 3, points: 75}],
	teams: [{teamName: 'Red Bull Racing', position: 1, points: 224}]
};

function session(standingsBefore = null) {
	return {sessionKey: 9094, runId: RUN, version: 1, phase: 'STARTED', standingsBefore};
}

function rowOf(table, label) {
	return within(table).getAllByRole('row').find(tr => within(tr).queryByText(label) !== null);
}

describe('ResultsPanel', () => {
	it('rendersNothingWhileResultsIsNull', () => {
		const {container} = render(<ResultsPanel results={null} session={session()} rows={ROWS}/>);

		expect(container.innerHTML).toBe('');
		expect(screen.queryByText(/classification/i)).toBeNull();
	});

	it('rendersNoClassificationOrGridBeforeResultsEvenWithTheStandingsBefore', () => {
		render(<ResultsPanel results={null} session={session(STANDINGS_BEFORE)} rows={ROWS}/>);

		expect(screen.queryByRole('table', {name: /classification/i})).toBeNull();
		expect(screen.queryByRole('table', {name: /grid/i})).toBeNull();
	});

	it('classificationShowsPositionLapsTimeGapPointsAndStatus', () => {
		render(<ResultsPanel results={RACE_RESULTS} session={session(STANDINGS_BEFORE)} rows={ROWS}/>);

		const table = screen.getByRole('table', {name: /classification/i});
		const winner = rowOf(table, 'VER');
		expect(within(winner).getByText('1')).toBeTruthy();
		expect(within(winner).getByText('78')).toBeTruthy();
		expect(within(winner).getByText('1:48:51.980')).toBeTruthy();
		expect(within(winner).getByText('25')).toBeTruthy();
		const second = rowOf(table, 'ALO');
		expect(within(second).getByText('+27.921')).toBeTruthy();
		expect(within(second).getByText('18')).toBeTruthy();
		expect(within(table).getAllByRole('row')).toHaveLength(1 + RACE_RESULTS.classification.length);
	});

	it('dnfDnsDsqBadgesRenderCorrectly', () => {
		const results = {
			...RACE_RESULTS,
			classification: [
				...RACE_RESULTS.classification,
				result({driverNumber: 44, status: 'DNS'}),
				result({driverNumber: 99, status: 'DSQ'})
			]
		};
		render(<ResultsPanel results={results} session={session()} rows={ROWS}/>);

		const table = screen.getByRole('table', {name: /classification/i});
		// Driver 20 retired but is classified 19th; driver 18 retired with no place.
		const magnussen = rowOf(table, 'MAG');
		expect(within(magnussen).getByText('19')).toBeTruthy();
		expect(within(magnussen).getByText('DNF').className).toContain('badge-dnf');
		const stroll = rowOf(table, 'STR');
		expect(within(stroll).getByText('DNF').className).toContain('badge-dnf');
		expect(within(stroll).getByText('—')).toBeTruthy();
		expect(within(rowOf(table, 'HAM')).getByText('DNS').className).toContain('badge-dns');
		expect(within(rowOf(table, '#99')).getByText('DSQ').className).toContain('badge-dsq');
		// A classified driver carries no badge.
		expect(within(rowOf(table, 'VER')).queryByText('CLASSIFIED')).toBeNull();
	});

	it('gridSectionRendersOnlyWhenGridRowsArePresent', () => {
		const {rerender} = render(<ResultsPanel results={RACE_RESULTS} session={session()} rows={ROWS}/>);
		expect(screen.queryByRole('table', {name: /grid/i})).toBeNull();

		const qualifying = {
			...RACE_RESULTS,
			grid: [{position: 1, driverNumber: 1, lapTime: '1:11.365'}, {position: 2, driverNumber: 14, lapTime: '1:11.449'}]
		};
		rerender(<ResultsPanel results={qualifying} session={session()} rows={ROWS}/>);

		const grid = screen.getByRole('table', {name: /grid/i});
		expect(within(rowOf(grid, 'VER')).getByText('1:11.365')).toBeTruthy();
		expect(within(grid).getAllByRole('row')).toHaveLength(3);
	});

	it('standingsShowStartValuesBeforeFinishedAndCurrentAfter', () => {
		const {rerender} = render(<ResultsPanel results={null} session={session(STANDINGS_BEFORE)} rows={ROWS}/>);

		let drivers = screen.getByRole('table', {name: /drivers' championship/i});
		expect(within(rowOf(drivers, 'VER')).getByText('119')).toBeTruthy();
		expect(within(drivers).queryByText('144')).toBeNull();
		let teams = screen.getByRole('table', {name: /teams' championship/i});
		expect(within(rowOf(teams, 'Red Bull Racing')).getByText('224')).toBeTruthy();
		expect(screen.getByText(/before the session/i)).toBeTruthy();

		rerender(<ResultsPanel results={RACE_RESULTS} session={session(STANDINGS_BEFORE)} rows={ROWS}/>);

		drivers = screen.getByRole('table', {name: /drivers' championship/i});
		expect(within(rowOf(drivers, 'VER')).getByText('144')).toBeTruthy();
		expect(within(rowOf(drivers, 'VER')).getByText('+25')).toBeTruthy();
		teams = screen.getByRole('table', {name: /teams' championship/i});
		expect(within(rowOf(teams, 'Red Bull Racing')).getByText('249')).toBeTruthy();
		expect(screen.getByText(/after the session/i)).toBeTruthy();
	});

	it('keepsTheStandingsBeforeUntilTheResultsCarryStandings', () => {
		const classificationOnly = {...RACE_RESULTS, drivers: [], teams: []};
		render(<ResultsPanel results={classificationOnly} session={session(STANDINGS_BEFORE)} rows={ROWS}/>);

		const drivers = screen.getByRole('table', {name: /drivers' championship/i});
		expect(within(rowOf(drivers, 'VER')).getByText('119')).toBeTruthy();
	});

	it('showsNoChampionshipInASessionWithoutStandings', () => {
		const practice = {...RACE_RESULTS, drivers: [], teams: []};
		render(<ResultsPanel results={practice} session={session()} rows={ROWS}/>);

		expect(screen.queryByRole('table', {name: /championship/i})).toBeNull();
		expect(screen.getByRole('table', {name: /classification/i})).toBeTruthy();
	});

	it('neverRendersNullOrUndefinedText', () => {
		const sparse = {
			...RACE_RESULTS,
			classification: [result({driverNumber: 77}), result({position: 3, driverNumber: 14})],
			grid: [{position: 1, driverNumber: 77, lapTime: null}]
		};
		const {container} = render(<ResultsPanel results={sparse} session={null} rows={null}/>);

		expect(container.textContent).not.toMatch(/null|undefined|NaN/);
		expect(container.textContent).toContain('#77');
	});
});
