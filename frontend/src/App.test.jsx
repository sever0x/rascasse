import {describe, it, expect, vi, beforeEach} from 'vitest';
import {render, screen} from '@testing-library/react';
import App from './App.jsx';
import {STATUS_LABEL} from './statusLabels.js';
import {useLiveLeaderboard} from './useLiveLeaderboard.js';

vi.mock('./useLiveLeaderboard.js', () => ({useLiveLeaderboard: vi.fn()}));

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
	});

	it('notFoundShowsNoSuchSessionNotTheApiText', () => {
		useLiveLeaderboard.mockReturnValue({
			status: 'not-found',
			rows: [],
			stale: false,
			apply: vi.fn()
		});

		render(<App/>);

		expect(screen.getByText('no such session')).toBeTruthy();
		expect(screen.queryByText(/No complete session/i)).toBeNull();
	});
});
