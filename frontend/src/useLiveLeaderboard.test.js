import {describe, it, expect, beforeEach, afterEach, vi} from 'vitest';
import {renderHook, act} from '@testing-library/react';
import {useLiveLeaderboard} from './useLiveLeaderboard.js';
import {FakeEventSource} from './testSupport/FakeEventSource.js';

function row(overrides = {}) {
	return {
		sessionKey: 9094,
		driverNumber: 1,
		runId: '2023-05-28T12:00:00.000Z',
		version: 1,
		eventTime: '2023-05-28T12:01:00.000Z',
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
		...overrides
	};
}

function okLeaderboard(body) {
	return {ok: true, status: 200, json: async () => body};
}

function notFoundLeaderboard() {
	return {ok: false, status: 404, json: async () => ({message: 'No complete session 9094 in the archive'})};
}

/** Renders the hook and flushes the cold GET so the SSE connection has had a chance to open. */
async function mountAndConnect(sessionKey = 9094, coldBody = {status: 'live', rows: []}) {
	globalThis.fetch = vi.fn().mockResolvedValue(okLeaderboard(coldBody));
	const utils = renderHook(({key}) => useLiveLeaderboard(key), {initialProps: {key: sessionKey}});
	await act(async () => {
		await vi.advanceTimersByTimeAsync(0);
	});
	return utils;
}

describe('useLiveLeaderboard', () => {
	beforeEach(() => {
		vi.useFakeTimers();
		FakeEventSource.reset();
		vi.stubGlobal('EventSource', FakeEventSource);
	});

	afterEach(() => {
		vi.unstubAllGlobals();
		vi.useRealTimers();
	});

	it('snapshotReplacesRows', async () => {
		const {result} = await mountAndConnect();
		const source = FakeEventSource.instances[0];

		act(() => {
			source.emit('snapshot', {seq: 0, runId: '2023-05-28T12:00:00.000Z', status: 'live', rows: [row()]});
		});

		expect(result.current.rows).toEqual([row()]);
		expect(result.current.status).toBe('live');
	});

	it('deltaMergesRows', async () => {
		const {result} = await mountAndConnect();
		const source = FakeEventSource.instances[0];

		act(() => {
			source.emit('snapshot', {
				seq: 0,
				runId: '2023-05-28T12:00:00.000Z',
				status: 'live',
				rows: [row({driverNumber: 1}), row({driverNumber: 2, code: 'HAM', position: 2})]
			});
		});
		act(() => {
			source.emit('delta', {
				seq: 1,
				runId: '2023-05-28T12:00:00.000Z',
				rows: [row({driverNumber: 2, code: 'HAM', position: 2, version: 2, lapNumber: 2})]
			});
		});

		const driverTwo = result.current.rows.find(candidate => candidate.driverNumber === 2);
		expect(driverTwo.lapNumber).toBe(2);
		expect(driverTwo.version).toBe(2);
		expect(result.current.rows).toHaveLength(2);
	});

	it('olderVersionIsIgnored', async () => {
		const {result} = await mountAndConnect();
		const source = FakeEventSource.instances[0];

		act(() => {
			source.emit('snapshot', {
				seq: 0,
				runId: '2023-05-28T12:00:00.000Z',
				status: 'live',
				rows: [row({version: 5, lapNumber: 5})]
			});
		});
		act(() => {
			source.emit('delta', {
				seq: 1,
				runId: '2023-05-28T12:00:00.000Z',
				rows: [row({version: 3, lapNumber: 3})]
			});
		});

		expect(result.current.rows[0].version).toBe(5);
		expect(result.current.rows[0].lapNumber).toBe(5);
	});

	it('equalVersionIsApplied', async () => {
		const {result} = await mountAndConnect();
		const source = FakeEventSource.instances[0];

		act(() => {
			source.emit('snapshot', {
				seq: 0,
				runId: '2023-05-28T12:00:00.000Z',
				status: 'live',
				rows: [row({version: 4, lapNumber: 4})]
			});
		});
		act(() => {
			source.emit('delta', {
				seq: 1,
				runId: '2023-05-28T12:00:00.000Z',
				rows: [row({version: 4, lapNumber: 9})]
			});
		});

		expect(result.current.rows[0].lapNumber).toBe(9);
	});

	it('deltaOfAnOlderRunThanTheLastSnapshotIsIgnored', async () => {
		const {result} = await mountAndConnect();
		const source = FakeEventSource.instances[0];

		act(() => {
			source.emit('snapshot', {
				seq: 0,
				runId: '2023-05-28T13:00:00.000Z',
				status: 'live',
				rows: [row({runId: '2023-05-28T13:00:00.000Z', version: 1, lapNumber: 1})]
			});
		});
		act(() => {
			source.emit('delta', {
				seq: 1,
				runId: '2023-05-28T12:00:00.000Z',
				rows: [row({runId: '2023-05-28T12:00:00.000Z', version: 99, lapNumber: 99})]
			});
		});

		expect(result.current.rows[0].lapNumber).toBe(1);
	});

	it('snapshotOfANewRunReplacesTheTableWholesale', async () => {
		const {result} = await mountAndConnect();
		const source = FakeEventSource.instances[0];

		act(() => {
			source.emit('snapshot', {
				seq: 0,
				runId: '2023-05-28T12:00:00.000Z',
				status: 'live',
				rows: [row({driverNumber: 1}), row({driverNumber: 2})]
			});
		});
		act(() => {
			source.emit('snapshot', {
				seq: 1,
				runId: '2023-05-28T14:00:00.000Z',
				status: 'starting',
				rows: [row({driverNumber: 1, runId: '2023-05-28T14:00:00.000Z', version: 1, position: null})]
			});
		});

		expect(result.current.rows).toHaveLength(1);
		expect(result.current.rows[0].driverNumber).toBe(1);
		expect(result.current.status).toBe('starting');
	});

	it('closedSourceIsRecreatedAfterOneTwoFiveFiveSeconds', async () => {
		await mountAndConnect();
		expect(FakeEventSource.instances).toHaveLength(1);

		act(() => FakeEventSource.instances[0].error(true));
		await act(async () => {
			await vi.advanceTimersByTimeAsync(999);
		});
		expect(FakeEventSource.instances).toHaveLength(1);
		await act(async () => {
			await vi.advanceTimersByTimeAsync(1);
		});
		expect(FakeEventSource.instances).toHaveLength(2);

		act(() => FakeEventSource.instances[1].error(true));
		await act(async () => {
			await vi.advanceTimersByTimeAsync(1999);
		});
		expect(FakeEventSource.instances).toHaveLength(2);
		await act(async () => {
			await vi.advanceTimersByTimeAsync(1);
		});
		expect(FakeEventSource.instances).toHaveLength(3);

		act(() => FakeEventSource.instances[2].error(true));
		await act(async () => {
			await vi.advanceTimersByTimeAsync(4999);
		});
		expect(FakeEventSource.instances).toHaveLength(3);
		await act(async () => {
			await vi.advanceTimersByTimeAsync(1);
		});
		expect(FakeEventSource.instances).toHaveLength(4);

		act(() => FakeEventSource.instances[3].error(true));
		await act(async () => {
			await vi.advanceTimersByTimeAsync(5000);
		});
		expect(FakeEventSource.instances).toHaveLength(5);
	});

	it('connectingSourceIsNotRecreated', async () => {
		await mountAndConnect();
		const source = FakeEventSource.instances[0];
		source.readyState = FakeEventSource.CONNECTING;

		act(() => source.error(false));
		await act(async () => {
			await vi.advanceTimersByTimeAsync(10000);
		});

		expect(FakeEventSource.instances).toHaveLength(1);
	});

	it('errorSetsReconnectingAndStale', async () => {
		const {result} = await mountAndConnect();

		act(() => FakeEventSource.instances[0].error(true));

		expect(result.current.status).toBe('reconnecting');
		expect(result.current.stale).toBe(true);
	});

	it('snapshotClearsStale', async () => {
		const {result} = await mountAndConnect();
		const source = FakeEventSource.instances[0];

		act(() => source.error(true));
		expect(result.current.stale).toBe(true);

		act(() => {
			source.emit('snapshot', {seq: 0, runId: '2023-05-28T12:00:00.000Z', status: 'live', rows: [row()]});
		});

		expect(result.current.stale).toBe(false);
	});

	it('notFoundOpensNoSource', async () => {
		globalThis.fetch = vi.fn().mockResolvedValue(notFoundLeaderboard());
		const {result} = renderHook(() => useLiveLeaderboard(9094));

		await act(async () => {
			await vi.advanceTimersByTimeAsync(0);
		});

		expect(result.current.status).toBe('not-found');
		expect(result.current.rows).toEqual([]);
		expect(FakeEventSource.instances).toHaveLength(0);
	});

	it('sessionSwitchClosesTheOldSourceAndClearsRows', async () => {
		const {result, rerender} = await mountAndConnect(9094);
		const firstSource = FakeEventSource.instances[0];
		act(() => {
			firstSource.emit('snapshot', {seq: 0, runId: '2023-05-28T12:00:00.000Z', status: 'live', rows: [row()]});
		});
		expect(result.current.rows).toHaveLength(1);

		globalThis.fetch = vi.fn().mockResolvedValue(okLeaderboard({status: 'starting', rows: []}));
		rerender({key: 9090});

		expect(firstSource.readyState).toBe(FakeEventSource.CLOSED);
		expect(result.current.rows).toEqual([]);
	});

	it('terminalStatusKeepsTheSourceOpen', async () => {
		const {result} = await mountAndConnect();
		const source = FakeEventSource.instances[0];

		act(() => {
			source.emit('status', {seq: 1, status: 'finished'});
		});

		expect(result.current.status).toBe('finished');
		expect(FakeEventSource.instances).toHaveLength(1);
		expect(source.readyState).not.toBe(FakeEventSource.CLOSED);
	});

	it('applyOpensAClosedSource', async () => {
		const {result} = await mountAndConnect();
		const source = FakeEventSource.instances[0];
		source.readyState = FakeEventSource.CLOSED;

		act(() => {
			result.current.apply({status: 'starting', rows: []});
		});

		expect(FakeEventSource.instances).toHaveLength(2);
		expect(result.current.status).toBe('starting');
		expect(result.current.rows).toEqual([]);
	});
});
