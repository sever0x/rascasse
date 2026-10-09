import {describe, it, expect, vi, beforeEach, afterEach} from 'vitest';
import {render, screen, within} from '@testing-library/react';
import App from './App.jsx';
import {STATUS_LABEL} from './statusLabels.js';
import {useLiveSession} from './useLiveSession.js';
import {FakeEventSource} from './testSupport/FakeEventSource.js';

vi.mock('./useLiveSession.js', () => ({useLiveSession: vi.fn()}));

// jsdom measures no width; the mock grid renders its children in place, as DashboardLayout.test does.
vi.mock('react-grid-layout', () => ({
	GridLayout: props => <div data-testid="grid">{props.children}</div>,
	useContainerWidth: () => ({width: 1200, containerRef: {current: null}, mounted: true, measureWidth: () => {}})
}));

function live(overrides = {}) {
	return {
		status: null,
		rows: [],
		stale: false,
		session: null,
		feed: [],
		results: null,
		playhead: null,
		speed: null,
		playheadReceivedAt: null,
		apply: vi.fn(),
		...overrides
	};
}

const blockById = id => document.querySelector(`[data-block="${id}"]`);

const RUN = '2023-05-28T12:00:00.000Z';

describe('STATUS_LABEL', () => {
	it('everyStatusHasOneLabel', () => {
		const statuses = [
			'starting', 'live', 'finished', 'stopped', 'failed',
			'unavailable', 'reconnecting', 'not-found'
		];
		for (const status of statuses) {
			expect(typeof STATUS_LABEL[status]).toBe('string');
			expect(STATUS_LABEL[status].length).toBeGreaterThan(0);
		}
		expect(Object.keys(STATUS_LABEL)).toHaveLength(statuses.length);
	});
});

describe('App', () => {
	beforeEach(() => {
		globalThis.fetch = vi.fn().mockResolvedValue({ok: true, json: async () => []});
		FakeEventSource.reset();
		vi.stubGlobal('EventSource', FakeEventSource);
		localStorage.clear();
		useLiveSession.mockReset();
	});

	afterEach(() => {
		vi.unstubAllGlobals();
	});

	it('notFoundShowsNoSuchSessionNotTheApiText', () => {
		useLiveSession.mockReturnValue(live({status: 'not-found'}));

		render(<App/>);

		expect(screen.queryByText('no such session')).not.toBeNull();
		expect(screen.queryByText(/No complete session/i)).toBeNull();
	});

	it('usesLiveSessionInsteadOfLiveLeaderboard', () => {
		useLiveSession.mockReturnValue(live({
			status: 'live',
			rows: [{driverNumber: 1, code: 'VER', fullName: 'Max Verstappen', position: 1, lapNumber: 12}]
		}));

		render(<App/>);

		expect(useLiveSession).toHaveBeenCalledWith(null);
		const tower = document.querySelector('[data-block="timing-tower"]');
		expect(tower).not.toBeNull();
		expect(within(tower).queryByText('VER')).not.toBeNull();
	});

	it('resultsBlockIsEmptyUntilResultsOrStandingsArrive', () => {
		useLiveSession.mockReturnValue(live());

		render(<App/>);

		expect(blockById('results')).not.toBeNull();
		expect(blockById('results').textContent).toBe('');
		expect(screen.queryByRole('button', {name: 'Reset layout'})).not.toBeNull();
	});

	it('resultsBlockShowsTheResultsPanel', () => {
		useLiveSession.mockReturnValue(live({
			status: 'finished',
			rows: [{driverNumber: 1, code: 'VER', fullName: 'Max Verstappen', position: 1}],
			results: {
				sessionKey: 9094, runId: RUN, version: 50, eventTime: '2023-05-28T14:57:10.585Z',
				classification: [{position: 1, driverNumber: 1, laps: 78, time: '1:48:51.980', gap: null, points: 25, status: 'CLASSIFIED'}],
				grid: [],
				drivers: [{driverNumber: 1, position: 1, positionStart: 1, points: 144, pointsStart: 119}],
				teams: []
			}
		}));

		render(<App/>);

		const results = blockById('results');
		expect(within(results).queryByRole('table', {name: 'Classification'})).not.toBeNull();
		expect(within(results).queryByText('144')).not.toBeNull();
	});

	it('everyBlockRendersItsOwnComponent', () => {
		useLiveSession.mockReturnValue(live({
			status: 'live',
			rows: [{driverNumber: 16, code: 'LEC', fullName: 'Charles Leclerc', teamColour: 'E8002D', position: 6}],
			feed: [
				{
					sessionKey: 9094, runId: RUN, id: 'rc1', eventTime: '2023-05-28T13:08:07Z', kind: 'INVESTIGATION',
					driverNumbers: [27], message: 'CAR 27 (HUL) UNDER INVESTIGATION'
				},
				{
					sessionKey: 9094, runId: RUN, id: 'tr1', eventTime: '2023-05-28T13:10:00Z', kind: 'TEAM_RADIO',
					driverNumbers: [16], recordingUrl: 'https://livetiming.formula1.com/radio/LEC.mp3'
				}
			]
		}));

		render(<App/>);

		const header = blockById('session-header');
		expect(header?.querySelector('.session-header'), 'session-header').not.toBeNull();

		const feed = blockById('race-control-feed');
		expect(feed?.querySelector('.feed-panel'), 'race-control-feed').not.toBeNull();
		expect(within(feed).queryByText(/UNDER INVESTIGATION/)).not.toBeNull();

		const radio = blockById('team-radio');
		expect(radio?.querySelector('.radio'), 'team-radio').not.toBeNull();
		expect(within(radio).queryByRole('button', {name: /Radio on/i})).not.toBeNull();
		expect(within(radio).queryByText('LEC')).not.toBeNull();

		expect(blockById('timing-tower')?.querySelector('table.leaderboard'), 'timing-tower').not.toBeNull();
	});
});
