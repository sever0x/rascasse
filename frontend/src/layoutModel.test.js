import {describe, it, expect} from 'vitest';
import {LAYOUT_BLOCKS, MAX_COLUMNS} from './blocks.js';
import {
	GAP_PX, MIN_COLUMN_PX, dropTargetAt, geometry, moveBlock, normalizeLayout, resizeAt, splitPair, tileRects
} from './layoutModel.js';

const ids = column => column.blocks.map(block => block.id);
const allIds = layout => layout.columns.flatMap(ids);

// A fixture of its own, so a change to the default layout does not move these numbers:
// [tower 74, radio 26] at 58 | [map 42, feed 34, results 24] at 42.
const TWO = {
	columns: [
		{size: 58, blocks: [{id: 'timing-tower', size: 74}, {id: 'team-radio', size: 26}]},
		{size: 42, blocks: [{id: 'track-map', size: 42}, {id: 'race-control-feed', size: 34}, {id: 'results', size: 24}]}
	]
};

describe('normalizeLayout', () => {
	it('dropsUnknownAndRepeatedBlocksAndAddsMissingOnesToTheLastColumn', () => {
		const raw = {
			columns: [
				{size: 60, blocks: [{id: 'timing-tower', size: 70}, {id: 'weather-radar', size: 10}, {id: 'timing-tower', size: 5}]},
				{size: 40, blocks: [{id: 'team-radio', size: 20}, {id: 'results', size: 40}]}
			]
		};

		const layout = normalizeLayout(raw);

		expect(ids(layout.columns[0])).toEqual(['timing-tower']);
		expect(ids(layout.columns[1])).toEqual(['team-radio', 'results', 'track-map', 'race-control-feed']);
		expect(layout.columns[1].blocks[2].size).toBe(30);
	});

	it('removesAColumnLeftEmpty', () => {
		const raw = {columns: [{size: 50, blocks: [{id: 'old-block', size: 1}]}, {size: 50, blocks: [{id: 'results', size: 1}]}]};

		const layout = normalizeLayout(raw);

		expect(layout.columns).toHaveLength(1);
		expect(allIds(layout).toSorted()).toEqual([...LAYOUT_BLOCKS].toSorted());
	});

	it('refusesMoreColumnsThanTheMaximum', () => {
		const columns = LAYOUT_BLOCKS.map(id => ({size: 1, blocks: [{id, size: 1}]}));

		expect(columns.length).toBeGreaterThan(MAX_COLUMNS);
		expect(normalizeLayout({columns})).toBeNull();
	});
});

describe('moveBlock', () => {
	it('swapExchangesTheBlocksAndKeepsEverySlot', () => {
		const next = moveBlock(TWO, 'timing-tower', {kind: 'swap', id: 'results'});

		expect(ids(next.columns[0])).toEqual(['results', 'team-radio']);
		expect(ids(next.columns[2 - 1])).toEqual(['track-map', 'race-control-feed', 'timing-tower']);
		const sizes = layout => layout.columns.map(column => [column.size, column.blocks.map(block => block.size)]);
		expect(sizes(next)).toEqual(sizes(TWO));
	});

	it('insertMovesABlockDownItsOwnColumn', () => {
		const next = moveBlock(TWO, 'track-map', {kind: 'insert', column: 1, index: 3});

		expect(ids(next.columns[1])).toEqual(['race-control-feed', 'results', 'track-map']);
		expect(next.columns[1].blocks[2].size).toBe(42);
	});

	it('insertWhereTheBlockAlreadyIsChangesNothing', () => {
		expect(moveBlock(TWO, 'race-control-feed', {kind: 'insert', column: 1, index: 1})).toBe(TWO);
		expect(moveBlock(TWO, 'race-control-feed', {kind: 'insert', column: 1, index: 2})).toBe(TWO);
	});

	it('insertIntoAnotherColumnTakesTheAverageHeightThere', () => {
		const next = moveBlock(TWO, 'results', {kind: 'insert', column: 0, index: 1});

		expect(ids(next.columns[0])).toEqual(['timing-tower', 'results', 'team-radio']);
		expect(next.columns[0].blocks[1].size).toBe(50);
		expect(ids(next.columns[1])).toEqual(['track-map', 'race-control-feed']);
	});

	it('aColumnLeftEmptyIsRemoved', () => {
		const three = moveBlock(TWO, 'results', {kind: 'column', index: 2});
		expect(three.columns).toHaveLength(3);

		const back = moveBlock(three, 'results', {kind: 'insert', column: 0, index: 0});

		expect(back.columns).toHaveLength(2);
		expect(ids(back.columns[0])).toEqual(['results', 'timing-tower', 'team-radio']);
	});

	it('columnOpensANewColumnAtTheEdge', () => {
		const left = moveBlock(TWO, 'team-radio', {kind: 'column', index: 0});

		expect(left.columns.map(ids)).toEqual([
			['team-radio'],
			['timing-tower'],
			['track-map', 'race-control-feed', 'results']
		]);
		expect(left.columns[0].size).toBe(50);
	});

	it('columnNextToTheBlocksOwnLoneColumnChangesNothing', () => {
		const three = moveBlock(TWO, 'results', {kind: 'column', index: 2});

		expect(moveBlock(three, 'results', {kind: 'column', index: 2})).toBe(three);
		expect(moveBlock(three, 'results', {kind: 'column', index: 3})).toBe(three);
	});

	it('columnIsRefusedAtTheMaximum', () => {
		const three = moveBlock(TWO, 'results', {kind: 'column', index: 2});

		expect(moveBlock(three, 'track-map', {kind: 'column', index: 0})).toBe(three);
	});

	it('everyMoveKeepsEveryBlockExactlyOnce', () => {
		const targets = layout => [
			...LAYOUT_BLOCKS.map(id => ({kind: 'swap', id})),
			...layout.columns.flatMap((column, c) => column.blocks.map((_, index) => ({kind: 'insert', column: c, index}))
				.concat({kind: 'insert', column: c, index: column.blocks.length})),
			...[0, 1, 2, 3].map(index => ({kind: 'column', index}))
		];
		let layout = TWO;
		for (let step = 0; step < 200; step++) {
			const id = LAYOUT_BLOCKS[step % LAYOUT_BLOCKS.length];
			const options = targets(layout).filter(target => target.kind !== 'column' || target.index <= layout.columns.length);
			layout = moveBlock(layout, id, options[(step * 7) % options.length]);

			expect(allIds(layout).toSorted(), `step ${step}`).toEqual([...LAYOUT_BLOCKS].toSorted());
			expect(normalizeLayout(layout), `step ${step}`).toEqual(layout);
		}
	});
});

describe('splitPair', () => {
	it('movesTheBorderAndKeepsTheTotal', () => {
		const [a, b] = splitPair(60, 40, 600, 400, 100, 100);

		expect(a).toBe(70);
		expect(b).toBe(30);
	});

	it('stopsAtTheMinimumOnEitherSide', () => {
		expect(splitPair(60, 40, 600, 400, 5000, 100)).toEqual([90, 10]);
		expect(splitPair(60, 40, 600, 400, -5000, 100)).toEqual([10, 90]);
	});

	it('movesNothingWhenThePairIsTooSmall', () => {
		expect(splitPair(60, 40, 60, 40, 30, 100)).toEqual([60, 40]);
	});
});

describe('resizeAt', () => {
	it('resizesOnlyTheTwoNeighbours', () => {
		const width = 1000 + GAP_PX;
		const splitter = geometry(TWO).splitters.find(item => item.kind === 'columns');

		const next = resizeAt(TWO, splitter, -80, width, 800);

		expect(next.columns.map(column => column.size)).toEqual([50, 50]);
		expect(next.columns.map(ids)).toEqual(TWO.columns.map(ids));
	});

	it('keepsAColumnAtItsMinimumWidth', () => {
		const width = 1000 + GAP_PX;
		const splitter = geometry(TWO).splitters.find(item => item.kind === 'columns');

		const next = resizeAt(TWO, splitter, 2000, width, 800);

		expect(next.columns[1].size).toBe(MIN_COLUMN_PX / 10);
	});
});

describe('geometry', () => {
	it('tilesFillTheSpaceWithoutOverlap', () => {
		const rects = Object.entries(tileRects(TWO, 1208, 816));
		const area = rects.reduce((total, [, rect]) => total + rect.width * rect.height, 0);

		expect(rects).toHaveLength(LAYOUT_BLOCKS.length);
		for (const [index, [a, ra]] of rects.entries()) {
			for (const [b, rb] of rects.slice(index + 1)) {
				const apart = ra.left + ra.width <= rb.left || rb.left + rb.width <= ra.left
					|| ra.top + ra.height <= rb.top || rb.top + rb.height <= ra.top;
				expect(apart, `${a} and ${b}`).toBe(true);
			}
		}
		// Two columns, one gap across; three gaps in all across the stacks (1 left, 2 right).
		expect(area).toBeCloseTo(1200 * 816 - 1200 * 0.58 * GAP_PX - 1200 * 0.42 * 2 * GAP_PX, 0);
	});
});

describe('dropTargetAt', () => {
	// 1208 x 816: 1200 x 800 to share after the gaps, the left column 696 wide, the right one from 704.
	const W = 1208;
	const H = 816;

	it('theMiddleOfABlockSwaps', () => {
		expect(dropTargetAt(TWO, 'timing-tower', 900, 160, W, H)).toEqual({kind: 'swap', id: 'track-map'});
	});

	it('theTopOfABlockInsertsAboveIt', () => {
		expect(dropTargetAt(TWO, 'timing-tower', 900, 20, W, H)).toEqual({kind: 'insert', column: 1, index: 0});
	});

	it('theBottomOfABlockInsertsBelowIt', () => {
		const results = tileRects(TWO, W, H).results;

		expect(dropTargetAt(TWO, 'timing-tower', 900, results.top + results.height - 5, W, H))
			.toEqual({kind: 'insert', column: 1, index: 3});
	});

	it('anEdgeOpensANewColumn', () => {
		expect(dropTargetAt(TWO, 'results', 5, 400, W, H)).toEqual({kind: 'column', index: 0});
		expect(dropTargetAt(TWO, 'results', W - 5, 400, W, H)).toEqual({kind: 'column', index: 2});
	});

	it('aDropThatChangesNothingHasNoTarget', () => {
		expect(dropTargetAt(TWO, 'track-map', 900, 160, W, H)).toBeNull();
		expect(dropTargetAt(TWO, 'track-map', 900, 20, W, H)).toBeNull();
	});

	it('aPointerInAGapCountsForTheNearestColumn', () => {
		expect(dropTargetAt(TWO, 'results', 699, 300, W, H)).toEqual({kind: 'swap', id: 'timing-tower'});
		expect(dropTargetAt(TWO, 'timing-tower', 703, 160, W, H)).toEqual({kind: 'swap', id: 'track-map'});
	});

	it('anUnmeasuredDashboardHasNoTarget', () => {
		expect(dropTargetAt(TWO, 'results', 10, 10, 0, 0)).toBeNull();
	});
});
