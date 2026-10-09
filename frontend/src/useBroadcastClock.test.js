import {describe, it, expect, beforeEach, afterEach, vi} from 'vitest';
import {renderHook, act} from '@testing-library/react';
import {useBroadcastClock} from './useBroadcastClock.js';
import {useLiveSession} from './useLiveSession.js';
import {FakeEventSource} from './testSupport/FakeEventSource.js';

const PLAYHEAD = '2023-05-28T13:03:04.000Z';
const RUN_A = '2023-05-28T12:00:00.000Z';
const RUN_B = '2023-05-28T15:00:00.000Z';

/** The clock over a real `useLiveSession`, with the cold GET flushed and the source open. */
async function connectClock() {
	globalThis.fetch = vi.fn().mockResolvedValue({
		ok: true,
		status: 200,
		json: async () => ({status: 'live', rows: [], session: null, feed: [], results: null})
	});
	const {result} = renderHook(() => useBroadcastClock(useLiveSession(9094)));
	await act(async () => {
		await vi.advanceTimersByTimeAsync(0);
	});
	return {result, source: FakeEventSource.instances[0]};
}

describe('useBroadcastClock', () => {
	beforeEach(() => {
		vi.useFakeTimers();
		FakeEventSource.reset();
		vi.stubGlobal('EventSource', FakeEventSource);
	});

	afterEach(() => {
		vi.unstubAllGlobals();
		vi.useRealTimers();
	});

	it('currentTimeAdvancesBySpeedTimesElapsedWallTime', () => {
		const live = {status: 'live', playhead: PLAYHEAD, speed: 25, playheadReceivedAt: Date.now()};
		const {result} = renderHook(() => useBroadcastClock(live));

		vi.advanceTimersByTime(2000);

		expect(result.current()).toBe(Date.parse(PLAYHEAD) + 50_000);
	});

	it('currentTimeJumpsToTheNewPlayheadOnEachStatusFrame', async () => {
		globalThis.fetch = vi.fn().mockResolvedValue({
			ok: true,
			status: 200,
			json: async () => ({status: 'live', rows: [], session: null, feed: [], results: null})
		});
		const {result} = renderHook(() => useBroadcastClock(useLiveSession(9094)));
		await act(async () => {
			await vi.advanceTimersByTimeAsync(0);
		});
		const source = FakeEventSource.instances[0];

		act(() => source.emit('status', {seq: 1, status: 'live', playhead: PLAYHEAD, speed: 25}));
		act(() => {
			vi.advanceTimersByTime(1000);
		});
		expect(result.current()).toBe(Date.parse(PLAYHEAD) + 25_000);

		act(() => source.emit('status', {seq: 2, status: 'live', playhead: '2023-05-28T13:03:40.000Z', speed: 25}));

		expect(result.current()).toBe(Date.parse('2023-05-28T13:03:40.000Z'));
	});

	it('statusBehindTheRunningClockDoesNotPullItBack', async () => {
		const {result, source} = await connectClock();

		act(() => source.emit('status', {seq: 1, status: 'live', playhead: PLAYHEAD, speed: 25}));
		act(() => {
			vi.advanceTimersByTime(1000);
		});
		expect(result.current()).toBe(Date.parse(PLAYHEAD) + 25_000);

		act(() => source.emit('status', {seq: 2, status: 'live', playhead: '2023-05-28T13:03:24.000Z', speed: 25}));

		expect(result.current()).toBe(Date.parse(PLAYHEAD) + 25_000);
	});

	it('clockHoldsItsLastValueWhileTheStreamReconnects', async () => {
		const {result, source} = await connectClock();
		act(() => source.emit('snapshot', {seq: 0, runId: RUN_A, status: 'live', rows: [], session: null, feed: [], results: null}));
		act(() => source.emit('status', {seq: 1, status: 'live', playhead: PLAYHEAD, speed: 25}));
		act(() => {
			vi.advanceTimersByTime(1000);
		});
		expect(result.current()).toBe(Date.parse(PLAYHEAD) + 25_000);

		act(() => source.error(false));
		expect(result.current()).toBe(Date.parse(PLAYHEAD) + 25_000);
		act(() => {
			vi.advanceTimersByTime(3000);
		});
		expect(result.current()).toBe(Date.parse(PLAYHEAD) + 25_000);

		// Back on air: the same run, and serving's playhead has moved on meanwhile.
		act(() => source.emit('snapshot', {seq: 0, runId: RUN_A, status: 'live', rows: [], session: null, feed: [], results: null}));
		act(() => source.emit('status', {seq: 1, status: 'live', playhead: '2023-05-28T13:05:00.000Z', speed: 25}));
		expect(result.current()).toBe(Date.parse('2023-05-28T13:05:00.000Z'));
	});

	it('newRunStartsTheClockFromItsOwnPlayhead', async () => {
		const {result, source} = await connectClock();
		act(() => source.emit('snapshot', {seq: 0, runId: RUN_A, status: 'live', rows: [], session: null, feed: [], results: null}));
		act(() => source.emit('status', {seq: 1, status: 'live', playhead: '2023-05-28T14:50:00.000Z', speed: 25}));
		act(() => {
			vi.advanceTimersByTime(1000);
		});
		expect(result.current()).toBe(Date.parse('2023-05-28T14:50:25.000Z'));

		act(() => source.emit('snapshot', {seq: 0, runId: RUN_B, status: 'starting', rows: [], session: null, feed: [], results: null}));
		act(() => source.emit('status', {seq: 1, status: 'live', playhead: PLAYHEAD, speed: 25}));

		expect(result.current()).toBe(Date.parse(PLAYHEAD));
	});

	it('currentTimeHoldsStillWhileTheBroadcastIsNotLive', () => {
		const live = {status: 'finished', playhead: PLAYHEAD, speed: 25, playheadReceivedAt: Date.now()};
		const {result} = renderHook(() => useBroadcastClock(live));

		vi.advanceTimersByTime(5000);

		expect(result.current()).toBe(Date.parse(PLAYHEAD));
	});

	it('currentTimeIsNullBeforeTheFirstPlayhead', () => {
		const live = {status: 'starting', playhead: null, speed: null, playheadReceivedAt: null};
		const {result} = renderHook(() => useBroadcastClock(live));

		expect(result.current()).toBeNull();
	});
});
