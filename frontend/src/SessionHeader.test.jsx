import {describe, it, expect, beforeEach, afterEach, vi} from 'vitest';
import {render, act} from '@testing-library/react';
import SessionHeader from './SessionHeader.jsx';

const TRACK_FLAGS = ['GREEN', 'YELLOW', 'DOUBLE_YELLOW', 'SC', 'VSC', 'VSC_ENDING', 'RED', 'CHEQUERED'];

function state(overrides = {}) {
	return {
		sessionKey: 9090,
		runId: '2026-09-30T10:00:00.000Z',
		version: 1,
		eventTime: '2023-05-27T14:00:00Z',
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

function summary(overrides = {}) {
	return {
		sessionKey: 9090,
		year: 2023,
		country: 'Monaco',
		circuit: 'Monte Carlo',
		sessionName: 'Qualifying',
		sessionType: 'Qualifying',
		dateStart: '2023-05-27T14:00Z',
		...overrides
	};
}

function weather(overrides = {}) {
	return {
		airTemperature: 23.4,
		trackTemperature: 45.1,
		humidity: 52,
		pressure: 1015.2,
		windSpeed: 1.8,
		windDirection: 187,
		rainfall: false,
		...overrides
	};
}

// The broadcast clock as `useBroadcastClock` hands it over: a function the header reads on its own
// timer. `at` moves the time on air the next read gives.
function broadcastClock(start) {
	let now = Date.parse(start);
	const read = () => now;
	read.at = time => {
		now = Date.parse(time);
	};
	return read;
}

function clockText(container) {
	return container.querySelector('.session-clock')?.textContent;
}

// The header reads the clock every 250 ms; one tick is enough for a new time on air to show.
function tick() {
	act(() => {
		vi.advanceTimersByTime(250);
	});
}

describe('SessionHeader', () => {
	beforeEach(() => {
		vi.useFakeTimers();
	});

	afterEach(() => {
		vi.useRealTimers();
	});

	it('trackFlagRendersEveryStateOfTheEnum', () => {
		const labels = new Set();
		for (const flag of TRACK_FLAGS) {
			const {container, unmount} = render(
				<SessionHeader session={state({trackFlag: flag})} summary={summary()} clock={() => null}
				               status="live"/>);
			const element = container.querySelector('.track-flag');
			expect(element?.className ?? '').toContain(`flag-${flag.toLowerCase().replace('_', '-')}`);
			expect(element.textContent).not.toBe('');
			labels.add(element.textContent);
			unmount();
		}
		expect(labels.size).toBe(TRACK_FLAGS.length);
	});

	it('yellowSectorsAreListedAndHiddenWhenThereAreNone', () => {
		const {container, rerender} = render(
			<SessionHeader session={state({trackFlag: 'YELLOW', yellowSectors: [7, 12]})} summary={summary()}
			               clock={() => null} status="live"/>);
		expect(container.querySelector('.yellow-sectors')?.textContent ?? '').toContain('7, 12');

		rerender(<SessionHeader session={state({yellowSectors: []})} summary={summary()} clock={() => null}
		                        status="live"/>);
		expect(container.querySelector('.yellow-sectors')).toBeNull();
	});

	it('qualifyingClockCountsDownFromRunningSince', () => {
		// Q1 of 9090: 18:00 from 14:00:00, red flag at 14:06:49, 11:11 left after the restart at
		// 14:17:00, zero at 14:28:11.
		const clock = broadcastClock('2023-05-27T14:00:00Z');
		const running = state({
			qualifyingPart: 1,
			partClock: {durationSeconds: 1080, remainingSeconds: 1080, runningSince: '2023-05-27T14:00:00Z'}
		});
		const {container, rerender} = render(
			<SessionHeader session={running} summary={summary()} clock={clock} status="live"/>);
		expect(clockText(container)).toBe('18:00');

		clock.at('2023-05-27T14:06:49Z');
		tick();
		expect(clockText(container)).toBe('11:11');

		const restarted = state({
			qualifyingPart: 1,
			partClock: {durationSeconds: 1080, remainingSeconds: 671, runningSince: '2023-05-27T14:17:00Z'}
		});
		clock.at('2023-05-27T14:17:00Z');
		rerender(<SessionHeader session={restarted} summary={summary()} clock={clock} status="live"/>);
		tick();
		expect(clockText(container)).toBe('11:11');

		clock.at('2023-05-27T14:28:11Z');
		tick();
		expect(clockText(container)).toBe('0:00');

		clock.at('2023-05-27T14:29:00Z');
		tick();
		expect(clockText(container)).toBe('0:00');
	});

	it('qualifyingClockFreezesWhenRunningSinceIsNull', () => {
		const clock = broadcastClock('2023-05-27T14:06:49Z');
		const stopped = state({
			qualifyingPart: 1,
			trackFlag: 'RED',
			partClock: {durationSeconds: 1080, remainingSeconds: 671, runningSince: null}
		});
		const {container} = render(<SessionHeader session={stopped} summary={summary()} clock={clock}
		                                          status="live"/>);
		expect(clockText(container)).toBe('11:11');

		clock.at('2023-05-27T14:16:59Z');
		tick();
		expect(clockText(container)).toBe('11:11');
	});

	it('qualifyingPartIsShownNextToTheClock', () => {
		const {container} = render(
			<SessionHeader session={state({
				qualifyingPart: 2,
				partClock: {durationSeconds: 900, remainingSeconds: 900, runningSince: null}
			})} summary={summary()} clock={() => null} status="live"/>);
		expect(container.querySelector('.session-part')?.textContent).toBe('Q2');
		expect(clockText(container)).toBe('15:00');
	});

	it('practiceClockRunsToDateEndIgnoringRedFlag', () => {
		// Practice 1 of 9087 ends at 12:30:00; the red flags at 12:07:05 and 12:26:16 do not stop it.
		const practice = summary({
			sessionKey: 9087,
			sessionName: 'Practice 1',
			sessionType: 'Practice',
			dateStart: '2023-05-26T11:30Z',
			dateEnd: '2023-05-26T12:30Z'
		});
		const clock = broadcastClock('2023-05-26T11:30:00Z');
		const {container, rerender} = render(
			<SessionHeader session={state({sessionKey: 9087})} summary={practice} clock={clock} status="live"/>);
		expect(clockText(container)).toBe('1:00:00');

		clock.at('2023-05-26T12:07:05Z');
		rerender(<SessionHeader session={state({sessionKey: 9087, trackFlag: 'RED'})} summary={practice}
		                        clock={clock} status="live"/>);
		tick();
		expect(clockText(container)).toBe('22:55');

		clock.at('2023-05-26T12:26:16Z');
		tick();
		expect(clockText(container)).toBe('3:44');

		clock.at('2023-05-26T12:31:00Z');
		tick();
		expect(clockText(container)).toBe('0:00');
	});

	it('practiceShowsNoClockWithoutDateEndOrPlayhead', () => {
		const practice = summary({sessionType: 'Practice', sessionName: 'Practice 1'});
		const {container, rerender} = render(
			<SessionHeader session={state()} summary={practice} clock={broadcastClock('2023-05-26T12:00:00Z')}
			               status="live"/>);
		expect(container.querySelector('.session-clock')).toBeNull();

		rerender(<SessionHeader session={state()} summary={{...practice, dateEnd: '2023-05-26T12:30Z'}}
		                        clock={() => null} status="live"/>);
		expect(container.querySelector('.session-clock')).toBeNull();
	});

	it('raceShowsNoClock', () => {
		const race = summary({sessionKey: 9094, sessionName: 'Race', sessionType: 'Race',
			dateEnd: '2023-05-28T15:00Z'});
		const {container} = render(
			<SessionHeader session={state({sessionKey: 9094})} summary={race}
			               clock={broadcastClock('2023-05-28T13:30:00Z')} status="live"/>);
		expect(container.querySelector('.track-flag')).not.toBeNull();
		expect(container.querySelector('.session-clock')).toBeNull();
	});

	it('clockHoldsItsLastValueWhileReconnecting', () => {
		// The broadcast clock falls back to the last playhead while the stream reconnects - up to
		// 25 s of air time behind at 25x. The header keeps the time it last showed instead.
		const practice = summary({sessionType: 'Practice', dateEnd: '2023-05-26T12:30Z'});
		const liveClock = broadcastClock('2023-05-26T12:00:00Z');
		const {container, rerender} = render(
			<SessionHeader session={state()} summary={practice} clock={liveClock} status="live"/>);
		liveClock.at('2023-05-26T12:00:24Z');
		tick();
		expect(clockText(container)).toBe('29:36');

		const fallenBack = broadcastClock('2023-05-26T12:00:00Z');
		rerender(<SessionHeader session={state()} summary={practice} clock={fallenBack} status="reconnecting"/>);
		tick();
		expect(clockText(container)).toBe('29:36');
		tick();
		expect(clockText(container)).toBe('29:36');

		const resumed = broadcastClock('2023-05-26T12:00:30Z');
		rerender(<SessionHeader session={state()} summary={practice} clock={resumed} status="live"/>);
		tick();
		expect(clockText(container)).toBe('29:30');
	});

	it('rainIndicatorShowsOnlyWhenRainfallIsTrue', () => {
		const {container, rerender} = render(
			<SessionHeader session={state({weather: weather({rainfall: false})})} summary={summary()}
			               clock={() => null} status="live"/>);
		expect(container.querySelector('.rain')).toBeNull();

		rerender(<SessionHeader session={state({weather: weather({rainfall: true})})} summary={summary()}
		                        clock={() => null} status="live"/>);
		expect(container.querySelector('.rain')).not.toBeNull();

		rerender(<SessionHeader session={state({weather: null})} summary={summary()} clock={() => null}
		                        status="live"/>);
		expect(container.querySelector('.rain')).toBeNull();
	});

	it('weatherShowsTrackAirAndWind', () => {
		const {container} = render(
			<SessionHeader session={state({weather: weather()})} summary={summary()} clock={() => null}
			               status="live"/>);
		const text = container.querySelector('.weather')?.textContent ?? '';
		expect(text).toContain('Track 45.1');
		expect(text).toContain('Air 23.4');
		expect(text).toContain('Wind 1.8');
	});

	it('neverRendersNullOrUndefinedText', () => {
		const bare = state({
			trackFlag: null,
			yellowSectors: null,
			qualifyingPart: 1,
			partClock: {durationSeconds: 1080, remainingSeconds: null, runningSince: null},
			weather: weather({
				airTemperature: null, trackTemperature: null, humidity: null, pressure: null,
				windSpeed: null, windDirection: null, rainfall: null
			})
		});
		const cases = [
			[null, null],
			[bare, null],
			[bare, summary({sessionName: null, circuit: null, country: null, year: null})],
			[state(), summary({sessionType: 'Practice', dateEnd: 'not a date'})]
		];
		for (const [session, sessionSummary] of cases) {
			const {container, unmount} = render(
				<SessionHeader session={session} summary={sessionSummary} clock={() => null} status={null}/>);
			expect(container.textContent).not.toMatch(/null|undefined|NaN/);
			unmount();
		}
	});
});
