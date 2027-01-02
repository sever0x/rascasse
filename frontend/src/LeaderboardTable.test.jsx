import {describe, it, expect, vi, afterEach} from 'vitest';
import {act, render, screen} from '@testing-library/react';
import LeaderboardTable from './LeaderboardTable.jsx';

function row(overrides = {}) {
	return {
		driverNumber: 1,
		code: 'VER',
		fullName: 'Max Verstappen',
		teamName: 'Red Bull Racing',
		teamColour: '3671C6',
		position: 1,
		positionDelta: 0,
		gapToLeader: null,
		lapNumber: 1,
		lastLap: null,
		tyre: 'SOFT',
		tyreAge: 1,
		interval: null,
		sector1: null,
		sector2: null,
		sector3: null,
		segments1: null,
		segments2: null,
		segments3: null,
		pitStops: 0,
		pitOutLap: false,
		...overrides
	};
}

function facts(overrides = {}) {
	return {
		best: null,
		bestByPart: {},
		bestSectors: [],
		gapToFastest: null,
		penalties: [],
		underInvestigation: false,
		blackAndWhite: false,
		...overrides
	};
}

function sessionState(overrides = {}) {
	return {
		sessionKey: 9094,
		runId: '2023-05-28T12:00:00.000Z',
		version: 1,
		eventTime: '2023-05-28T13:03:04Z',
		phase: 'STARTED',
		qualifyingPart: null,
		partClock: null,
		knockoutFrom: null,
		eliminatedFrom: null,
		trackFlag: 'GREEN',
		yellowSectors: [],
		drsEnabled: null,
		weather: null,
		sessionBest: null,
		sessionBestSectors: [],
		drivers: {},
		...overrides
	};
}

function blueFlag(driverNumber, eventTime) {
	return {
		sessionKey: 9094,
		runId: '2023-05-28T12:00:00.000Z',
		id: `${driverNumber}-${eventTime}`,
		eventTime,
		kind: 'BLUE_FLAG',
		driverNumbers: [driverNumber],
		message: `WAVED BLUE FLAG FOR CAR ${driverNumber}`
	};
}

const BEST_SECTORS = [
	{sector: 1, driverNumber: 16, time: '19.730'},
	{sector: 2, driverNumber: 10, time: '35.628'},
	{sector: 3, driverNumber: 16, time: '20.059'}
];

const rowOf = code => screen.getByText(code).closest('tr');

// Asserts the cell exists, so a missing column fails on an expect and not on a TypeError.
const cellOf = (code, column) => {
	const cell = rowOf(code).querySelector(`td.${column}`);
	expect(cell, `${code} ${column}`).not.toBeNull();
	return cell;
};

const codesInOrder = container => Array.from(container.querySelectorAll('tbody tr strong')).map(node => node.textContent);

const miniClasses = code => Array.from(cellOf(code, 'mini-sectors').querySelectorAll('.mini-sector')).map(node => node.className);

describe('LeaderboardTable', () => {
	afterEach(() => {
		vi.useRealTimers();
	});

	it('rendersTwentyTwoRowsInsideTheScrollBox', () => {
		const rows = Array.from({length: 22}, (_, index) => row({driverNumber: index + 1, position: 22 - index}));

		const {container} = render(<LeaderboardTable rows={rows} sessionType="Race"/>);

		const positions = [...container.querySelectorAll('.tower-scroll tbody td.position')].map(td => td.textContent);
		expect(positions).toEqual(Array.from({length: 22}, (_, index) => String(index + 1)));
	});

	it('leaderGapIsADash', () => {
		render(<LeaderboardTable rows={[row({position: 1, gapToLeader: null})]} sessionType="Race"/>);
		expect(cellOf('VER', 'gap').textContent).toBe('—');
	});

	it('gapInPracticeNeverShowsGapToLeader', () => {
		render(<LeaderboardTable rows={[row({position: 2, gapToLeader: '+1.500'})]} sessionType="Practice"/>);
		expect(cellOf('VER', 'gap').textContent).toBe('');
	});

	it('nullGapInARaceIsAnEmptyCell', () => {
		render(<LeaderboardTable rows={[row({position: 2, gapToLeader: null})]} sessionType="Race"/>);
		expect(cellOf('VER', 'gap').textContent).toBe('');
	});

	it('nullLastLapIsAnEmptyCell', () => {
		render(<LeaderboardTable rows={[row({lastLap: null})]} sessionType="Race"/>);
		expect(cellOf('VER', 'last-lap').textContent).toBe('');
	});

	it('neverRendersNullOrUndefinedText', () => {
		const allNull = row({
			code: null,
			fullName: null,
			teamName: null,
			teamColour: null,
			position: null,
			positionDelta: null,
			gapToLeader: null,
			lapNumber: null,
			lastLap: null,
			tyre: null,
			tyreAge: null
		});
		const {container} = render(<LeaderboardTable rows={[allNull]} sessionType="Race"/>);
		expect(container.textContent).not.toMatch(/null/i);
		expect(container.textContent).not.toMatch(/undefined/i);
	});

	it('positionDeltaIsSigned', () => {
		const {container} = render(
			<LeaderboardTable
				rows={[
					row({driverNumber: 1, code: 'AAA', position: 1, positionDelta: 4}),
					row({driverNumber: 2, code: 'BBB', position: 2, positionDelta: -2}),
					row({driverNumber: 3, code: 'CCC', position: 3, positionDelta: 0})
				]}
				sessionType="Race"
			/>
		);
		expect(container.textContent).toContain('+4');
		expect(container.textContent).toContain('-2');
		expect(container.textContent).toContain('0');
	});

	it('rowsAreOrderedByPositionWithUnplacedDriversLast', () => {
		const {container} = render(
			<LeaderboardTable
				rows={[
					row({driverNumber: 16, code: 'LEC', position: 6}),
					row({driverNumber: 99, code: 'NOP', position: null}),
					row({driverNumber: 1, code: 'VER', position: 1}),
					row({driverNumber: 14, code: 'ALO', position: 2})
				]}
				sessionType="Race"
			/>
		);
		expect(codesInOrder(container)).toEqual(['VER', 'ALO', 'LEC', 'NOP']);
	});

	it('intervalColumnHiddenOutsideRace', () => {
		const rows = [row({position: 2, interval: '+1.204'})];

		const {container, rerender} = render(<LeaderboardTable rows={rows} sessionType="Practice"/>);
		expect(screen.queryByRole('columnheader', {name: 'Interval'})).toBeNull();
		expect(container.querySelector('td.interval')).toBeNull();

		rerender(<LeaderboardTable rows={rows} sessionType="Race"/>);
		expect(screen.queryByRole('columnheader', {name: 'Interval'})).not.toBeNull();
		expect(cellOf('VER', 'interval').textContent).toBe('+1.204');
	});

	it('sectorColourIsPurpleWhenMatchingSessionBest', () => {
		const session = sessionState({
			sessionBestSectors: BEST_SECTORS,
			drivers: {16: facts({bestSectors: ['19.730', '35.700', '20.059']})}
		});
		render(
			<LeaderboardTable
				rows={[row({driverNumber: 16, code: 'LEC', lapNumber: 51, sector1: '19.730', sector2: '35.700', sector3: '20.059'})]}
				sessionType="Race"
				session={session}
			/>
		);
		expect(cellOf('LEC', 's1').textContent).toBe('19.730');
		expect(cellOf('LEC', 's1').classList.contains('best-session')).toBe(true);
		expect(cellOf('LEC', 's3').classList.contains('best-session')).toBe(true);
	});

	it('sectorColourIsGreenWhenMatchingPersonalBest', () => {
		const session = sessionState({
			sessionBestSectors: BEST_SECTORS,
			drivers: {16: facts({bestSectors: ['19.730', '35.700', '20.059']})}
		});
		render(
			<LeaderboardTable
				rows={[row({driverNumber: 16, code: 'LEC', lapNumber: 51, sector1: '19.900', sector2: '35.700', sector3: '20.300'})]}
				sessionType="Race"
				session={session}
			/>
		);
		expect(cellOf('LEC', 's2').classList.contains('best-personal')).toBe(true);
		expect(cellOf('LEC', 's2').classList.contains('best-session')).toBe(false);
	});

	it('sectorColourIsWhiteOtherwise', () => {
		const session = sessionState({
			sessionBestSectors: BEST_SECTORS,
			drivers: {16: facts({bestSectors: ['19.730', '35.700', '20.059']})}
		});
		render(
			<LeaderboardTable
				rows={[row({driverNumber: 16, code: 'LEC', lapNumber: 51, sector1: '19.900', sector2: '35.700', sector3: '20.300'})]}
				sessionType="Race"
				session={session}
			/>
		);
		const s1 = cellOf('LEC', 's1');
		expect(s1.textContent).toBe('19.900');
		expect(s1.classList.contains('best-session')).toBe(false);
		expect(s1.classList.contains('best-personal')).toBe(false);
	});

	it('lastLapIsPurpleWhenThePreviousLapIsTheSessionBest', () => {
		const session = sessionState({
			sessionBest: {driverNumber: 44, lapNumber: 33, time: '1:15.650'},
			drivers: {44: facts({best: {driverNumber: 44, lapNumber: 33, time: '1:15.650'}})}
		});
		render(
			<LeaderboardTable
				rows={[row({driverNumber: 44, code: 'HAM', lapNumber: 34, lastLap: '1:15.650'})]}
				sessionType="Race"
				session={session}
			/>
		);
		expect(cellOf('HAM', 'last-lap').classList.contains('best-session')).toBe(true);
	});

	it('lastLapIsGreenWhenThePreviousLapIsThePersonalBest', () => {
		const session = sessionState({
			sessionBest: {driverNumber: 44, lapNumber: 33, time: '1:15.650'},
			drivers: {1: facts({best: {driverNumber: 1, lapNumber: 40, time: '1:16.100'}})}
		});
		render(
			<LeaderboardTable
				rows={[row({driverNumber: 1, code: 'VER', lapNumber: 41, lastLap: '1:16.100'})]}
				sessionType="Race"
				session={session}
			/>
		);
		const lastLap = cellOf('VER', 'last-lap');
		expect(lastLap.classList.contains('best-personal')).toBe(true);
		expect(lastLap.classList.contains('best-session')).toBe(false);
	});

	it('lastLapIsWhiteWhenThePreviousLapIsNeitherBest', () => {
		const session = sessionState({
			sessionBest: {driverNumber: 44, lapNumber: 33, time: '1:15.650'},
			drivers: {44: facts({best: {driverNumber: 44, lapNumber: 33, time: '1:15.650'}})}
		});
		render(
			<LeaderboardTable
				rows={[row({driverNumber: 44, code: 'HAM', lapNumber: 36, lastLap: '1:16.001'})]}
				sessionType="Race"
				session={session}
			/>
		);
		const lastLap = cellOf('HAM', 'last-lap');
		expect(lastLap.textContent).toBe('1:16.001');
		expect(lastLap.classList.contains('best-session')).toBe(false);
		expect(lastLap.classList.contains('best-personal')).toBe(false);
	});

	it('miniSectorColourMapsTheOpenF1Codes', () => {
		render(
			<LeaderboardTable
				rows={[row({segments1: [2048, 2049, 2051], segments2: [2064], segments3: []})]}
				sessionType="Race"
			/>
		);
		expect(miniClasses('VER')).toEqual([
			'mini-sector mini-yellow',
			'mini-sector mini-green',
			'mini-sector mini-purple',
			'mini-sector mini-pit'
		]);
	});

	it('unknownMiniSectorCodeIsGrey', () => {
		render(<LeaderboardTable rows={[row({segments1: [0, 2050, 2052]})]} sessionType="Race"/>);
		expect(miniClasses('VER')).toEqual([
			'mini-sector mini-none',
			'mini-sector mini-none',
			'mini-sector mini-none'
		]);
	});

	it('pitStopsAndOutBadgeRenderFromTheirFields', () => {
		render(
			<LeaderboardTable
				rows={[
					row({driverNumber: 11, code: 'PER', position: 16, pitStops: 2, pitOutLap: true}),
					row({driverNumber: 1, code: 'VER', position: 1, pitStops: 1, pitOutLap: false})
				]}
				sessionType="Race"
			/>
		);
		expect(cellOf('PER', 'pits').textContent).toBe('2');
		expect(cellOf('PER', 'badges').textContent).toContain('OUT');
		expect(cellOf('VER', 'pits').textContent).toBe('1');
		expect(cellOf('VER', 'badges').textContent).not.toContain('OUT');
	});

	it('gapColumnUsesGapToFastestInPractice', () => {
		const session = sessionState({
			drivers: {
				55: facts({best: {driverNumber: 55, lapNumber: 24, time: '1:13.372'}, gapToFastest: null}),
				14: facts({best: {driverNumber: 14, lapNumber: 20, time: '1:13.710'}, gapToFastest: '+0.338'}),
				44: facts({best: {driverNumber: 44, lapNumber: 22, time: '1:14.035'}, gapToFastest: '+0.663'})
			}
		});
		render(
			<LeaderboardTable
				rows={[
					row({driverNumber: 55, code: 'SAI', position: 1, gapToLeader: '+9.999'}),
					row({driverNumber: 14, code: 'ALO', position: 2, gapToLeader: '+9.999'}),
					row({driverNumber: 44, code: 'HAM', position: 3, gapToLeader: '+9.999'}),
					row({driverNumber: 2, code: 'SAR', position: 20})
				]}
				sessionType="Practice"
				session={session}
			/>
		);
		expect(cellOf('SAI', 'gap').textContent).toBe('—');
		expect(cellOf('ALO', 'gap').textContent).toBe('+0.338');
		expect(cellOf('HAM', 'gap').textContent).toBe('+0.663');
		expect(cellOf('SAR', 'gap').textContent).toBe('');
	});

	it('gapColumnUsesGapToLeaderInRace', () => {
		const session = sessionState({drivers: {14: facts({gapToFastest: '+0.338'})}});
		render(
			<LeaderboardTable
				rows={[
					row({driverNumber: 1, code: 'VER', position: 1}),
					row({driverNumber: 14, code: 'ALO', position: 2, gapToLeader: '+27.921'})
				]}
				sessionType="Race"
				session={session}
			/>
		);
		expect(cellOf('VER', 'gap').textContent).toBe('—');
		expect(cellOf('ALO', 'gap').textContent).toBe('+27.921');
	});

	it('knockoutZoneHighlightsRowsAtOrBelowTheThreshold', () => {
		const rows = [
			row({driverNumber: 77, code: 'BOT', position: 15}),
			row({driverNumber: 2, code: 'SAR', position: 16}),
			row({driverNumber: 11, code: 'PER', position: 20})
		];

		const {rerender} = render(
			<LeaderboardTable rows={rows} sessionType="Qualifying" session={sessionState({qualifyingPart: 1, knockoutFrom: 16})}/>
		);
		expect(rowOf('BOT').classList.contains('knockout')).toBe(false);
		expect(rowOf('SAR').classList.contains('knockout')).toBe(true);
		expect(rowOf('PER').classList.contains('knockout')).toBe(true);

		rerender(<LeaderboardTable rows={rows} sessionType="Qualifying" session={sessionState({qualifyingPart: 3, knockoutFrom: null})}/>);
		expect(rowOf('SAR').classList.contains('knockout')).toBe(false);

		rerender(<LeaderboardTable rows={rows} sessionType="Race" session={sessionState({qualifyingPart: null, knockoutFrom: 16})}/>);
		expect(rowOf('SAR').classList.contains('knockout')).toBe(false);
	});

	it('eliminatedRowsAreMarkedAndLeaveTheKnockoutZone', () => {
		render(
			<LeaderboardTable
				rows={[
					row({driverNumber: 18, code: 'STR', position: 14}),
					row({driverNumber: 2, code: 'SAR', position: 16}),
					row({driverNumber: 10, code: 'GAS', position: 7})
				]}
				sessionType="Qualifying"
				session={sessionState({qualifyingPart: 2, knockoutFrom: 11, eliminatedFrom: 16})}
			/>
		);
		expect(rowOf('STR').classList.contains('knockout')).toBe(true);
		expect(rowOf('SAR').classList.contains('eliminated')).toBe(true);
		expect(rowOf('SAR').classList.contains('knockout')).toBe(false);
		expect(rowOf('GAS').classList.contains('eliminated')).toBe(false);
		expect(rowOf('GAS').classList.contains('knockout')).toBe(false);
	});

	it('beforeStartShowsGridTitleAndGridOrder', () => {
		const rows = [
			row({driverNumber: 16, code: 'LEC', position: 6}),
			row({driverNumber: 31, code: 'OCO', position: 3}),
			row({driverNumber: 1, code: 'VER', position: 1}),
			row({driverNumber: 55, code: 'SAI', position: 4}),
			row({driverNumber: 14, code: 'ALO', position: 2}),
			row({driverNumber: 44, code: 'HAM', position: 5})
		];

		const {container, rerender} = render(
			<LeaderboardTable rows={rows} sessionType="Race" session={sessionState({phase: 'NOT_STARTED'})}/>
		);
		expect(screen.queryByRole('heading', {name: 'Grid'})).not.toBeNull();
		expect(codesInOrder(container)).toEqual(['VER', 'ALO', 'OCO', 'SAI', 'HAM', 'LEC']);

		rerender(<LeaderboardTable rows={rows} sessionType="Race" session={sessionState({phase: 'STARTED'})}/>);
		expect(screen.queryByRole('heading', {name: 'Grid'})).toBeNull();
	});

	it('lapCounterShowsCurrentOverScheduledWhenKnown', () => {
		render(
			<LeaderboardTable
				rows={[
					row({driverNumber: 14, code: 'ALO', position: 2, lapNumber: 33}),
					row({driverNumber: 1, code: 'VER', position: 1, lapNumber: 34})
				]}
				sessionType="Race"
				scheduledLaps={78}
			/>
		);
		expect(screen.queryByText('LAP 34/78')).not.toBeNull();
	});

	it('lapCounterNeverPassesTheScheduledDistance', () => {
		// Monaco 2023: the leader's lap back to the pits after the flag is lap 79 of a 78-lap race.
		const {container} = render(
			<LeaderboardTable
				rows={[row({driverNumber: 1, code: 'VER', position: 1, lapNumber: 79})]}
				sessionType="Race"
				scheduledLaps={78}
			/>
		);
		expect(screen.queryByText('LAP 78/78')).not.toBeNull();
		expect(container.querySelector('.lap-counter')?.textContent).toBe('LAP 78/78');
	});

	it('lastLapIsWhiteWhenItMatchesTheSessionBestTimeOnAnotherLap', () => {
		const session = sessionState({
			sessionBest: {driverNumber: 44, lapNumber: 33, time: '1:15.650'},
			drivers: {44: facts({best: {driverNumber: 44, lapNumber: 33, time: '1:15.650'}})}
		});
		render(
			<LeaderboardTable
				rows={[row({driverNumber: 44, code: 'HAM', lapNumber: 41, lastLap: '1:15.650'})]}
				sessionType="Race"
				session={session}
			/>
		);
		const lastLap = cellOf('HAM', 'last-lap');
		expect(lastLap.classList.contains('best-session')).toBe(false);
		expect(lastLap.classList.contains('best-personal')).toBe(false);
	});

	it('lapCounterShowsOnlyCurrentWhenScheduledIsMissing', () => {
		const {container} = render(
			<LeaderboardTable
				rows={[row({driverNumber: 1, code: 'VER', position: 1, lapNumber: 34})]}
				sessionType="Race"
			/>
		);
		expect(screen.queryByText('LAP 34')).not.toBeNull();
		expect(container.textContent).not.toContain('LAP 34/');
	});

	it('blueFlagFadesAfterFifteenSecondsOfBroadcastTime', () => {
		vi.useFakeTimers();
		const flaggedAt = Date.parse('2023-05-28T13:30:00Z');
		let playhead = flaggedAt + 5_000;
		const clock = () => playhead;
		const rows = [row({driverNumber: 20, code: 'MAG', position: 18}), row({driverNumber: 1, code: 'VER', position: 1})];
		const feed = [blueFlag(20, '2023-05-28T13:30:00Z')];

		const {rerender} = render(<LeaderboardTable rows={rows} sessionType="Race" feed={feed} clock={clock}/>);
		expect(cellOf('MAG', 'badges').textContent).toContain('BLUE');
		expect(cellOf('VER', 'badges').textContent).not.toContain('BLUE');

		playhead = flaggedAt + 14_999;
		act(() => vi.advanceTimersByTime(1_000));
		expect(cellOf('MAG', 'badges').textContent).toContain('BLUE');

		playhead = flaggedAt + 15_000;
		act(() => vi.advanceTimersByTime(1_000));
		expect(cellOf('MAG', 'badges').textContent).not.toContain('BLUE');

		// A new flag to the same driver starts the fifteen seconds again.
		const renewed = [...feed, blueFlag(20, '2023-05-28T13:30:20Z')];
		playhead = flaggedAt + 21_000;
		rerender(<LeaderboardTable rows={rows} sessionType="Race" feed={renewed} clock={clock}/>);
		act(() => vi.advanceTimersByTime(1_000));
		expect(cellOf('MAG', 'badges').textContent).toContain('BLUE');

		playhead = flaggedAt + 34_999;
		act(() => vi.advanceTimersByTime(1_000));
		expect(cellOf('MAG', 'badges').textContent).toContain('BLUE');

		playhead = flaggedAt + 35_000;
		act(() => vi.advanceTimersByTime(1_000));
		expect(cellOf('MAG', 'badges').textContent).not.toContain('BLUE');
	});

	it('penaltyInvestigationAndBlackAndWhiteBadgesRenderFromSessionFacts', () => {
		const session = sessionState({
			drivers: {
				27: facts({
					penalties: [
						{seconds: 5, at: '2023-05-28T13:08:42Z', reason: 'TRACK LIMITS'},
						{seconds: 10, at: '2023-05-28T14:29:26Z', reason: 'SERVING PENALTY INCORRECTLY'}
					],
					underInvestigation: true,
					blackAndWhite: true
				})
			}
		});
		render(
			<LeaderboardTable
				rows={[row({driverNumber: 27, code: 'HUL', position: 17}), row({driverNumber: 1, code: 'VER', position: 1})]}
				sessionType="Race"
				session={session}
			/>
		);
		const badges = cellOf('HUL', 'badges').textContent;
		expect(badges).toContain('+5s');
		expect(badges).toContain('+10s');
		expect(badges).toContain('INV');
		expect(badges).toContain('B/W');
		expect(cellOf('VER', 'badges').textContent).toBe('');
	});

	it('neverRendersNullOrUndefinedTextForTheNewFields', () => {
		const allNull = row({
			interval: null,
			sector1: null,
			sector2: null,
			sector3: null,
			segments1: null,
			segments2: null,
			segments3: null,
			i1Speed: null,
			i2Speed: null,
			stSpeed: null,
			pitStops: null,
			pitOutLap: null,
			lapNumber: null,
			position: null
		});
		const sparse = sessionState({drivers: {1: facts()}});

		for (const sessionType of ['Race', 'Practice', 'Qualifying']) {
			for (const session of [null, sparse]) {
				const {container, unmount} = render(
					<LeaderboardTable rows={[allNull]} sessionType={sessionType} session={session} feed={[]} scheduledLaps={null}/>
				);
				expect(container.querySelector('td.badges'), sessionType).not.toBeNull();
				expect(container.textContent, sessionType).not.toMatch(/null/i);
				expect(container.textContent, sessionType).not.toMatch(/undefined/i);
				expect(container.textContent, sessionType).not.toMatch(/NaN/);
				unmount();
			}
		}
	});

	it('liveSectorAppearsWhenLapsFrameArrives', () => {
		const lap33 = row({driverNumber: 44, code: 'HAM', lapNumber: 33});
		const progress = (version, sectors, segments) => ({
			sessionKey: 9094, driverNumber: 44, runId: '2023-05-28T12:00:00.000Z', version, lapNumber: 33, sectors, segments
		});
		const {rerender} = render(
			<LeaderboardTable rows={[lap33]} sessionType="Race" laps={[progress(1, [null, null, null], [null, null, null])]}/>
		);
		expect(cellOf('HAM', 'live-sectors').querySelectorAll('.live-sector')).toHaveLength(3);
		expect(cellOf('HAM', 'live-sectors').textContent).toBe('');

		rerender(
			<LeaderboardTable
				rows={[lap33]}
				sessionType="Race"
				laps={[progress(2, ['19.760', null, null], [[2049, 2051], null, null])]}
			/>
		);
		const live = cellOf('HAM', 'live-sectors');
		expect(live.querySelector('.live-s1').textContent).toBe('19.760');
		expect(live.querySelector('.live-s2').textContent).toBe('');
		expect(Array.from(live.querySelectorAll('.live-s1 .mini-sector')).map(node => node.className)).toEqual([
			'mini-sector mini-green',
			'mini-sector mini-purple'
		]);
	});

	it('liveSectorsOfAnotherLapAreNotShown', () => {
		// The row has moved on to lap 34; the progress still describes lap 33 until the next tick.
		render(
			<LeaderboardTable
				rows={[row({driverNumber: 44, code: 'HAM', lapNumber: 34})]}
				sessionType="Race"
				laps={[{sessionKey: 9094, driverNumber: 44, runId: '2023-05-28T12:00:00.000Z', version: 4, lapNumber: 33,
					sectors: ['19.760', '35.647', null], segments: [[2049], [2049], null]}]}
			/>
		);
		expect(cellOf('HAM', 'live-sectors').textContent).toBe('');
	});

	it('previousLapStaysFromTheRow', () => {
		const lap34 = row({
			driverNumber: 44, code: 'HAM', lapNumber: 34, lastLap: '1:15.650',
			sector1: '19.760', sector2: '35.647', sector3: '20.243', segments1: [2049], segments2: [2048], segments3: [2049]
		});
		render(
			<LeaderboardTable
				rows={[lap34]}
				sessionType="Race"
				laps={[{sessionKey: 9094, driverNumber: 44, runId: '2023-05-28T12:00:00.000Z', version: 5, lapNumber: 34,
					sectors: ['20.425', null, null], segments: [[0, 2048], null, null]}]}
			/>
		);
		expect(cellOf('HAM', 'last-lap').textContent).toBe('1:15.650');
		expect(cellOf('HAM', 's1').textContent).toBe('19.760');
		expect(cellOf('HAM', 's2').textContent).toBe('35.647');
		expect(cellOf('HAM', 's3').textContent).toBe('20.243');
		expect(miniClasses('HAM')).toEqual(['mini-sector mini-green', 'mini-sector mini-yellow', 'mini-sector mini-green']);
		expect(cellOf('HAM', 'live-sectors').querySelector('.live-s1').textContent).toBe('20.425');
	});
});
