import {describe, it, expect, beforeEach, afterEach, vi} from 'vitest';
import {renderHook, act} from '@testing-library/react';
import {useBroadcastClock} from './useBroadcastClock.js';
import {useLiveSession} from './useLiveSession.js';
import {FakeEventSource} from './testSupport/FakeEventSource.js';

const PLAYHEAD = '2023-05-28T13:03:04.000Z';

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

		act(() => source.emit('status', {seq: 2, status: 'live', playhead: '2023-05-28T13:03:20.000Z', speed: 25}));

		expect(result.current()).toBe(Date.parse('2023-05-28T13:03:20.000Z'));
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
