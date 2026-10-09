import {describe, it, expect} from 'vitest';
import {BLOCK_IDS, BLOCK_TITLES, DEFAULT_LAYOUT, LAYOUT_BLOCKS, MAX_COLUMNS} from './blocks.js';
import {normalizeLayout} from './layoutModel.js';

const idsOf = layout => layout.columns.flatMap(column => column.blocks.map(block => block.id));

describe('blocks', () => {
	it('defaultLayoutHoldsEveryLayoutBlockOnce', () => {
		expect(idsOf(DEFAULT_LAYOUT).toSorted()).toEqual([...LAYOUT_BLOCKS].toSorted());
	});

	it('defaultLayoutIsAlreadyNormal', () => {
		expect(normalizeLayout(DEFAULT_LAYOUT)).toEqual(DEFAULT_LAYOUT);
		expect(DEFAULT_LAYOUT.columns.length).toBeLessThanOrEqual(MAX_COLUMNS);
	});

	it('theSessionHeaderStaysOutOfTheLayout', () => {
		expect(LAYOUT_BLOCKS).not.toContain(BLOCK_IDS.SESSION_HEADER);
	});

	it('theTrackMapHasAPlace', () => {
		expect(BLOCK_IDS.TRACK_MAP).toBe('track-map');
		expect(idsOf(DEFAULT_LAYOUT)).toContain('track-map');
	});

	it('everyLayoutBlockHasATitle', () => {
		for (const id of LAYOUT_BLOCKS) {
			expect(BLOCK_TITLES[id], id).toMatch(/\S/);
		}
	});
});
