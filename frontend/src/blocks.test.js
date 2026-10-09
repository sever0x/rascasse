import {describe, it, expect} from 'vitest';
import {BLOCK_IDS, DEFAULT_LAYOUT, GRID_COLUMNS} from './blocks.js';

describe('blocks', () => {
	it('everyDefaultBlockHasAnIdAPositionAndASize', () => {
		expect(DEFAULT_LAYOUT.map(block => block.i)).toEqual([
			BLOCK_IDS.SESSION_HEADER,
			BLOCK_IDS.TIMING_TOWER,
			BLOCK_IDS.RACE_CONTROL_FEED,
			BLOCK_IDS.TEAM_RADIO,
			BLOCK_IDS.RESULTS
		]);
		for (const block of DEFAULT_LAYOUT) {
			expect(Object.values(BLOCK_IDS)).toContain(block.i);
			for (const field of ['x', 'y']) {
				expect(Number.isInteger(block[field]), `${block.i}.${field}`).toBe(true);
				expect(block[field], `${block.i}.${field}`).toBeGreaterThanOrEqual(0);
			}
			for (const field of ['w', 'h']) {
				expect(Number.isInteger(block[field]), `${block.i}.${field}`).toBe(true);
				expect(block[field], `${block.i}.${field}`).toBeGreaterThan(0);
			}
			expect(block.x + block.w, `${block.i} fits the grid`).toBeLessThanOrEqual(GRID_COLUMNS);
		}
	});

	it('defaultLayoutHasNoDuplicateIds', () => {
		const ids = DEFAULT_LAYOUT.map(block => block.i);

		expect(ids.length).toBeGreaterThan(0);
		expect(new Set(ids).size).toBe(ids.length);
	});

	it('reservesTheTrackMapIdWithoutADefaultPlace', () => {
		expect(BLOCK_IDS.TRACK_MAP).toBe('track-map');
		expect(DEFAULT_LAYOUT.map(block => block.i)).not.toContain('track-map');
	});

	it('defaultBlocksDoNotOverlap', () => {
		expect(DEFAULT_LAYOUT.length).toBeGreaterThan(0);
		for (const [index, a] of DEFAULT_LAYOUT.entries()) {
			for (const b of DEFAULT_LAYOUT.slice(index + 1)) {
				const apart = a.x + a.w <= b.x || b.x + b.w <= a.x || a.y + a.h <= b.y || b.y + b.h <= a.y;
				expect(apart, `${a.i} and ${b.i}`).toBe(true);
			}
		}
	});
});
