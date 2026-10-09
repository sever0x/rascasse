import {describe, it, expect, beforeEach, afterEach, vi} from 'vitest';
import {renderHook, act} from '@testing-library/react';
import {useLiveSession} from './useLiveSession.js';
import {FakeEventSource} from './testSupport/FakeEventSource.js';

const RUN_A = '2023-05-28T12:00:00.000Z';
const RUN_B = '2023-05-28T14:00:00.000Z';

function row(overrides = {}) {
	return {
		sessionKey: 9094,
		driverNumber: 1,
		runId: RUN_A,
		version: 1,
		eventTime: '2023-05-28T12:01:00.000Z',
		code: 'VER',
		position: 1,
		lapNumber: 1,
		...overrides
	};
}

function sessionState(overrides = {}) {
	return {
		sessionKey: 9094,
		runId: RUN_A,
		version: 1,
		eventTime: '2023-05-28T13:03:04Z',
		phase: 'STARTED',
		trackFlag: 'GREEN',
		yellowSectors: [],
		sessionBestSectors: [],
		drivers: {},
		...overrides
	};
}

function feedEvent(overrides = {}) {
	return {
		sessionKey: 9094,
		runId: RUN_A,
		id: 'a1',
		eventTime: '2023-05-28T13:05:00Z',
		kind: 'FLAG',
		driverNumbers: [],
		message: 'GREEN LIGHT - PIT EXIT OPEN',
		...overrides
	};
}

function sessionResults(overrides = {}) {
	return {
		sessionKey: 9094,
		runId: RUN_A,
		version: 1,
		eventTime: '2023-05-28T14:57:10.585Z',
		classification: [],
		grid: [],
		drivers: [],
		teams: [],
		...overrides
	};
}

function lapProgress(overrides = {}) {
	return {
		sessionKey: 9094,
		driverNumber: 44,
		runId: RUN_A,
		version: 1,
		lapNumber: 33,
		sectors: [null, null, null],
		segments: [null, null, null],
		...overrides
	};
}

function okLeaderboard(body) {
	return {ok: true, status: 200, json: async () => body};
}

function coldBody(overrides = {}) {
	return {status: 'live', rows: [], session: null, feed: [], results: null, ...overrides};
}

/** Renders the hook and flushes the cold GET so the SSE connection has had a chance to open. */
async function mountAndConnect(sessionKey = 9094, body = coldBody()) {
	globalThis.fetch = vi.fn().mockResolvedValue(okLeaderboard(body));
	const utils = renderHook(({key}) => useLiveSession(key), {initialProps: {key: sessionKey}});
	await act(async () => {
		await vi.advanceTimersByTimeAsync(0);
	});
	return utils;
}

function snapshot(overrides = {}) {
	return {seq: 0, runId: RUN_A, status: 'live', rows: [], session: null, feed: [], results: null, ...overrides};
}

describe('useLiveSession', () => {
	beforeEach(() => {
		vi.useFakeTimers();
		FakeEventSource.reset();
		vi.stubGlobal('EventSource', FakeEventSource);
	});

	afterEach(() => {
		vi.unstubAllGlobals();
		vi.useRealTimers();
	});

	it('sessionOfANewerRunReplacesEvenWithALowerVersion', async () => {
		const {result} = await mountAndConnect();
		const source = FakeEventSource.instances[0];
		act(() => source.emit('snapshot', snapshot({session: sessionState({version: 412, trackFlag: 'CHEQUERED'})})));

		act(() => source.emit('session', {seq: 1, state: sessionState({runId: RUN_B, version: 1, phase: 'NOT_STARTED'})}));

		expect(result.current.session).toMatchObject({runId: RUN_B, version: 1, phase: 'NOT_STARTED'});
	});

	it('sessionOfTheSameRunNeedsAVersionNotLower', async () => {
		const {result} = await mountAndConnect();
		const source = FakeEventSource.instances[0];
		act(() => source.emit('snapshot', snapshot({session: sessionState({version: 4, trackFlag: 'GREEN'})})));

		act(() => source.emit('session', {seq: 1, state: sessionState({version: 4, trackFlag: 'YELLOW'})}));
		expect(result.current.session).toMatchObject({version: 4, trackFlag: 'YELLOW'});

		act(() => source.emit('session', {seq: 2, state: sessionState({version: 5, trackFlag: 'RED'})}));
		expect(result.current.session).toMatchObject({version: 5, trackFlag: 'RED'});
	});

	it('olderSessionVersionOfTheSameRunIsIgnored', async () => {
		const {result} = await mountAndConnect();
		const source = FakeEventSource.instances[0];
		act(() => source.emit('snapshot', snapshot({session: sessionState({version: 7, trackFlag: 'RED'})})));

		act(() => source.emit('session', {seq: 1, state: sessionState({version: 6, trackFlag: 'GREEN'})}));

		expect(result.current.session).toMatchObject({version: 7, trackFlag: 'RED'});
	});

	it('sessionOfARunOlderThanTheLastSnapshotIsDropped', async () => {
		const {result} = await mountAndConnect();
		const source = FakeEventSource.instances[0];
		act(() => source.emit('snapshot', snapshot({runId: RUN_B, session: null})));

		act(() => source.emit('session', {seq: 1, state: sessionState({runId: RUN_A, version: 300})}));

		expect(result.current.session).toBeNull();
	});

	it('feedEventsAccumulateByIdAndSortByEventTime', async () => {
		const {result} = await mountAndConnect();
		const source = FakeEventSource.instances[0];
		act(() => source.emit('snapshot', snapshot({feed: [feedEvent({id: 'b', eventTime: '2023-05-28T13:10:00Z'})]})));

		act(() => source.emit('feed', {
			seq: 1,
			runId: RUN_A,
			events: [
				feedEvent({id: 'c', eventTime: '2023-05-28T13:20:00Z'}),
				feedEvent({id: 'a', eventTime: '2023-05-28T13:03:19.895Z'})
			]
		}));

		expect(result.current.feed.map(event => event.id)).toEqual(['a', 'b', 'c']);
	});

	it('duplicateFeedIdIsNotDuplicated', async () => {
		const {result} = await mountAndConnect();
		const source = FakeEventSource.instances[0];
		act(() => source.emit('snapshot', snapshot({feed: [feedEvent({id: 'a'})]})));

		act(() => source.emit('feed', {seq: 1, runId: RUN_A, events: [feedEvent({id: 'a'}), feedEvent({id: 'a'})]}));

		expect(result.current.feed).toHaveLength(1);
		expect(result.current.feed[0].id).toBe('a');
	});

	it('feedOfAnOlderRunIsDropped', async () => {
		const {result} = await mountAndConnect();
		const source = FakeEventSource.instances[0];
		act(() => source.emit('snapshot', snapshot({runId: RUN_B, feed: [feedEvent({runId: RUN_B, id: 'new'})]})));

		act(() => source.emit('feed', {seq: 1, runId: RUN_A, events: [feedEvent({id: 'old'})]}));

		expect(result.current.feed.map(event => event.id)).toEqual(['new']);
	});

	it('resultsOfANewerRunReplacesEvenWithALowerVersion', async () => {
		const {result} = await mountAndConnect();
		const source = FakeEventSource.instances[0];
		act(() => source.emit('snapshot', snapshot({results: sessionResults({version: 50})})));

		act(() => source.emit('results', {seq: 1, results: sessionResults({runId: RUN_B, version: 1})}));

		expect(result.current.results).toMatchObject({runId: RUN_B, version: 1});
	});

	it('olderResultsVersionOfTheSameRunIsIgnored', async () => {
		const {result} = await mountAndConnect();
		const source = FakeEventSource.instances[0];
		act(() => source.emit('snapshot', snapshot({results: sessionResults({version: 50})})));

		act(() => source.emit('results', {seq: 1, results: sessionResults({version: 49})}));

		expect(result.current.results).toMatchObject({version: 50});
	});

	it('resultsStartNullUntilFirstFrame', async () => {
		const {result} = await mountAndConnect();
		const source = FakeEventSource.instances[0];
		act(() => source.emit('snapshot', snapshot()));
		expect(result.current.results).toBeNull();

		act(() => source.emit('results', {seq: 1, results: sessionResults()}));

		expect(result.current.results).toEqual(sessionResults());
	});

	it('statusFramePlayheadAndSpeedAreExposed', async () => {
		const {result} = await mountAndConnect();
		const source = FakeEventSource.instances[0];
		expect(result.current.playhead).toBeNull();

		act(() => source.emit('status', {seq: 1, status: 'live', playhead: '2023-05-28T13:03:04Z', speed: 25}));

		expect(result.current.status).toBe('live');
		expect(result.current.playhead).toBe('2023-05-28T13:03:04Z');
		expect(result.current.speed).toBe(25);
		expect(result.current.playheadReceivedAt).toBe(Date.now());
	});

	it('statusFrameTelemetryIsExposedAndANewRunForgetsIt', async () => {
		const {result} = await mountAndConnect();
		const source = FakeEventSource.instances[0];
		expect(result.current.telemetry).toBeNull();

		act(() => source.emit('status', {seq: 1, status: 'live', playhead: '2023-05-28T13:03:04Z', speed: 25, telemetry: true}));
		expect(result.current.telemetry).toBe(true);

		act(() => source.emit('status', {seq: 2, status: 'live', playhead: '2023-05-28T13:03:05Z', speed: 25}));
		expect(result.current.telemetry).toBeNull();

		act(() => source.emit('status', {seq: 3, status: 'live', playhead: '2023-05-28T13:03:06Z', speed: 25, telemetry: false}));
		expect(result.current.telemetry).toBe(false);

		act(() => source.emit('snapshot', snapshot({runId: '2099-01-01T00:00:00.000Z'})));
		expect(result.current.telemetry).toBeNull();
	});

	it('snapshotFrameSeedsRowsSessionFeedAndResultsTogether', async () => {
		const {result} = await mountAndConnect();
		const source = FakeEventSource.instances[0];

		act(() => source.emit('snapshot', snapshot({
			status: 'finished',
			rows: [row(), row({driverNumber: 44, code: 'HAM', position: 4})],
			session: sessionState({phase: 'FINISHED'}),
			feed: [feedEvent()],
			results: sessionResults()
		})));

		expect(result.current.status).toBe('finished');
		expect(result.current.rows).toHaveLength(2);
		expect(result.current.session.phase).toBe('FINISHED');
		expect(result.current.feed).toEqual([feedEvent()]);
		expect(result.current.results).toEqual(sessionResults());
	});

	it('snapshotOfANewRunClearsWhatTheOldRunLeft', async () => {
		const {result} = await mountAndConnect();
		const source = FakeEventSource.instances[0];
		act(() => source.emit('snapshot', snapshot({
			rows: [row()],
			session: sessionState({version: 90}),
			feed: [feedEvent()],
			results: sessionResults()
		})));
		act(() => source.emit('status', {seq: 1, status: 'finished', playhead: '2023-05-28T14:57:10.585Z', speed: 25}));

		act(() => source.emit('snapshot', snapshot({seq: 2, runId: RUN_B, status: 'starting'})));

		expect(result.current.rows).toEqual([]);
		expect(result.current.session).toBeNull();
		expect(result.current.feed).toEqual([]);
		expect(result.current.results).toBeNull();
		expect(result.current.playhead).toBeNull();
		expect(result.current.status).toBe('starting');
	});

	it('runIdOfTheLastSnapshotIsExposed', async () => {
		const {result} = await mountAndConnect();
		const source = FakeEventSource.instances[0];
		expect(result.current.runId).toBeNull();

		act(() => source.emit('snapshot', snapshot({runId: RUN_A})));
		expect(result.current.runId).toBe(RUN_A);

		act(() => source.emit('snapshot', snapshot({runId: RUN_B, status: 'starting'})));
		expect(result.current.runId).toBe(RUN_B);
	});

	it('coldResponseSeedsSessionFeedAndResults', async () => {
		const {result} = await mountAndConnect(9094, coldBody({
			rows: [row()],
			session: sessionState(),
			feed: [feedEvent()],
			results: null
		}));

		expect(result.current.rows).toEqual([row()]);
		expect(result.current.session).toEqual(sessionState());
		expect(result.current.feed).toEqual([feedEvent()]);
		expect(result.current.results).toBeNull();
		expect(FakeEventSource.instances).toHaveLength(1);
	});

	it('sessionSwitchClearsSessionFeedAndResults', async () => {
		const {result, rerender} = await mountAndConnect(9094);
		const firstSource = FakeEventSource.instances[0];
		act(() => firstSource.emit('snapshot', snapshot({
			rows: [row()],
			session: sessionState(),
			feed: [feedEvent()],
			results: sessionResults()
		})));
		act(() => firstSource.emit('status', {seq: 1, status: 'live', playhead: '2023-05-28T13:03:04Z', speed: 25}));
		expect(result.current.session).not.toBeNull();
		expect(result.current.feed).toHaveLength(1);
		expect(result.current.results).not.toBeNull();
		expect(result.current.playhead).not.toBeNull();

		globalThis.fetch = vi.fn().mockResolvedValue(okLeaderboard(coldBody({status: 'starting'})));
		rerender({key: 9090});

		expect(firstSource.readyState).toBe(FakeEventSource.CLOSED);
		expect(result.current.rows).toEqual([]);
		expect(result.current.session).toBeNull();
		expect(result.current.feed).toEqual([]);
		expect(result.current.results).toBeNull();
		expect(result.current.playhead).toBeNull();
	});

	it('deltaOfAnOlderRunThanTheLastSnapshotIsIgnored', async () => {
		const {result} = await mountAndConnect();
		const source = FakeEventSource.instances[0];
		act(() => source.emit('snapshot', snapshot({runId: RUN_B, rows: [row({runId: RUN_B, lapNumber: 1})]})));

		act(() => source.emit('delta', {seq: 1, runId: RUN_A, rows: [row({version: 99, lapNumber: 99})]}));

		expect(result.current.rows).toMatchObject([{runId: RUN_B, lapNumber: 1}]);
	});

	it('closedSourceIsRecreatedAfterOneTwoFiveFiveSeconds', async () => {
		await mountAndConnect();

		for (const [index, delay] of [1000, 2000, 5000, 5000].entries()) {
			act(() => FakeEventSource.instances[index].error(true));
			await act(async () => {
				await vi.advanceTimersByTimeAsync(delay - 1);
			});
			expect(FakeEventSource.instances).toHaveLength(index + 1);
			await act(async () => {
				await vi.advanceTimersByTimeAsync(1);
			});
			expect(FakeEventSource.instances).toHaveLength(index + 2);
		}
	});

	it('applyPutsTheRestartEnvelopeInAndOpensAClosedSource', async () => {
		const {result} = await mountAndConnect();
		const source = FakeEventSource.instances[0];
		act(() => source.emit('snapshot', snapshot({rows: [row()], session: sessionState(), feed: [feedEvent()], results: sessionResults()})));
		source.readyState = FakeEventSource.CLOSED;

		act(() => result.current.apply({status: 'starting', rows: []}));

		expect(FakeEventSource.instances).toHaveLength(2);
		expect(result.current.status).toBe('starting');
		expect(result.current.rows).toEqual([]);
		expect(result.current.session).toBeNull();
		expect(result.current.feed).toEqual([]);
		expect(result.current.results).toBeNull();
	});

	it('lapsFrameIsAcceptedByRunAndVersionPerDriver', async () => {
		const {result} = await mountAndConnect();
		const source = FakeEventSource.instances[0];
		act(() => source.emit('snapshot', snapshot({laps: [lapProgress({version: 2})]})));
		expect(result.current.laps).toEqual([lapProgress({version: 2})]);

		const sectorOne = lapProgress({version: 3, sectors: ['19.760', null, null], segments: [[2049], null, null]});
		act(() => source.emit('laps', {seq: 1, runId: RUN_A, laps: [sectorOne, lapProgress({driverNumber: 1})]}));
		expect(result.current.laps).toHaveLength(2);
		expect(result.current.laps.find(progress => progress.driverNumber === 44)).toEqual(sectorOne);

		// An older version of the same run changes nothing; a newer run wins at any version.
		act(() => source.emit('laps', {seq: 2, runId: RUN_A, laps: [lapProgress({version: 2})]}));
		expect(result.current.laps.find(progress => progress.driverNumber === 44)).toEqual(sectorOne);

		act(() => source.emit('laps', {seq: 3, runId: RUN_B, laps: [lapProgress({runId: RUN_B, version: 1, lapNumber: 1})]}));
		expect(result.current.laps.find(progress => progress.driverNumber === 44)).toMatchObject({runId: RUN_B, lapNumber: 1});
	});

	it('lapsFrameOfARunOlderThanTheLastSnapshotIsDropped', async () => {
		const {result} = await mountAndConnect();
		const source = FakeEventSource.instances[0];
		act(() => source.emit('snapshot', snapshot({runId: RUN_B})));

		act(() => source.emit('laps', {seq: 1, runId: RUN_A, laps: [lapProgress({version: 50})]}));

		expect(result.current.laps).toEqual([]);
	});

	it('snapshotOfANewRunClearsTheLaps', async () => {
		const {result} = await mountAndConnect();
		const source = FakeEventSource.instances[0];
		act(() => source.emit('snapshot', snapshot({laps: [lapProgress()]})));

		act(() => source.emit('snapshot', snapshot({seq: 1, runId: RUN_B, status: 'starting'})));

		expect(result.current.laps).toEqual([]);
	});
});
