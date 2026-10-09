import {LAYOUT_BLOCKS, MAX_COLUMNS} from './blocks.js';

/**
 * The tiling layout of the dashboard: columns side by side, each a stack of blocks. Every function
 * here is pure and returns a new layout, so the component can compare, store and animate them.
 *
 * The layout is a tiling by construction. A move changes which block sits in which slot, and a
 * resize moves one border between two neighbours. Neither can open a hole or lay one block over
 * another, which a free grid with compaction does when a block is dragged across it.
 */

/** Pixels between two panels; the splitters sit in these gaps. */
export const GAP_PX = 8;

// A pointer this close to the left or right edge of the dashboard drops the block into a new column.
const EDGE_PX = 28;

// The top and bottom quarter of a block insert above or below it; the middle swaps the two blocks.
const INSERT_BAND = 0.25;

const isWeight = value => typeof value === 'number' && Number.isFinite(value) && value > 0;

const sum = values => values.reduce((total, value) => total + value, 0);

const mean = values => (values.length === 0 ? 1 : sum(values) / values.length);

const round = value => Math.round(value * 100) / 100;

/**
 * A layout that holds every block of `LAYOUT_BLOCKS` exactly once, or `null` when `raw` is not a
 * layout at all.
 *
 * A saved layout can come from an older build: a block that no longer exists is dropped, a block it
 * does not hold joins the last column, a column left empty is removed. A weight that is not a
 * positive number makes the whole layout unreadable rather than guessed at.
 */
export function normalizeLayout(raw) {
	if (raw === null || typeof raw !== 'object' || !Array.isArray(raw.columns)) {
		return null;
	}
	const known = new Set(LAYOUT_BLOCKS);
	const seen = new Set();
	const columns = [];
	for (const column of raw.columns) {
		if (column === null || typeof column !== 'object' || !isWeight(column.size) || !Array.isArray(column.blocks)) {
			return null;
		}
		const blocks = [];
		for (const block of column.blocks) {
			if (block === null || typeof block !== 'object' || !isWeight(block.size)) {
				return null;
			}
			if (known.has(block.id) && !seen.has(block.id)) {
				seen.add(block.id);
				blocks.push({id: block.id, size: block.size});
			}
		}
		if (blocks.length > 0) {
			columns.push({size: column.size, blocks});
		}
	}
	if (columns.length === 0 || columns.length > MAX_COLUMNS) {
		return null;
	}
	const missing = LAYOUT_BLOCKS.filter(id => !seen.has(id));
	if (missing.length > 0) {
		const last = columns[columns.length - 1];
		const size = mean(last.blocks.map(block => block.size));
		last.blocks = [...last.blocks, ...missing.map(id => ({id, size}))];
	}
	return {columns};
}

/** Whether two layouts put the same blocks in the same slots at the same weights. */
export function sameLayout(a, b) {
	return JSON.stringify(a) === JSON.stringify(b);
}

/** The column and the index in it of block `id`, or `null`. */
export function slotOf(layout, id) {
	for (let column = 0; column < layout.columns.length; column++) {
		const index = layout.columns[column].blocks.findIndex(block => block.id === id);
		if (index >= 0) {
			return {column, index};
		}
	}
	return null;
}

function withoutBlock(layout, id) {
	const slot = slotOf(layout, id);
	const columns = layout.columns.map((column, c) => (
		c === slot.column ? {...column, blocks: column.blocks.filter(block => block.id !== id)} : column
	));
	const emptied = columns[slot.column].blocks.length === 0;
	return {columns: emptied ? columns.filter((_, c) => c !== slot.column) : columns, slot, emptied};
}

/**
 * Moves block `id` to `target` and returns the new layout, or the same layout when the move changes
 * nothing.
 *
 * - `{kind: 'swap', id}` exchanges the two blocks. Each slot keeps its size, so the tiling stays
 *   exactly as it was.
 * - `{kind: 'insert', column, index}` puts the block in a column before the block now at `index`
 *   (`index` = the column's length puts it last). It takes the average height of its new column.
 * - `{kind: 'column', index}` opens a new column at `index` (0 = far left) with the block alone in
 *   it, at the average column width.
 *
 * A column the block leaves empty is removed. Indexes in `target` count the layout before the move.
 */
export function moveBlock(layout, id, target) {
	const from = slotOf(layout, id);
	if (from === null || target == null) {
		return layout;
	}
	if (target.kind === 'swap') {
		const to = slotOf(layout, target.id);
		if (to === null || target.id === id) {
			return layout;
		}
		const columns = layout.columns.map(column => ({
			...column,
			blocks: column.blocks.map(block => {
				if (block.id === id) {
					return {...block, id: target.id};
				}
				return block.id === target.id ? {...block, id} : block;
			})
		}));
		return {columns};
	}
	if (target.kind === 'insert') {
		const sameColumn = target.column === from.column;
		if (sameColumn && (target.index === from.index || target.index === from.index + 1)) {
			return layout;
		}
		const moving = layout.columns[from.column].blocks[from.index];
		const {columns, emptied} = withoutBlock(layout, id);
		let column = target.column;
		let index = target.index;
		if (emptied && column > from.column) {
			column -= 1;
		}
		if (sameColumn && index > from.index) {
			index -= 1;
		}
		const host = columns[column];
		const size = sameColumn ? moving.size : mean(host.blocks.map(block => block.size));
		const blocks = [...host.blocks.slice(0, index), {id, size}, ...host.blocks.slice(index)];
		return {columns: columns.map((current, c) => (c === column ? {...current, blocks} : current))};
	}
	if (target.kind === 'column') {
		const alone = layout.columns[from.column].blocks.length === 1;
		if (alone && (target.index === from.column || target.index === from.column + 1)) {
			return layout;
		}
		const {columns, emptied} = withoutBlock(layout, id);
		if (columns.length >= MAX_COLUMNS) {
			return layout;
		}
		let index = target.index;
		if (emptied && index > from.column) {
			index -= 1;
		}
		const fresh = {size: mean(columns.map(column => column.size)), blocks: [{id, size: 1}]};
		const next = {columns: [...columns.slice(0, index), fresh, ...columns.slice(index)]};
		return sameLayout(next, layout) ? layout : next;
	}
	return layout;
}

/**
 * Moves the border between two neighbours by `deltaPx`, for a splitter. `a` and `b` are the weights
 * of the two, `pxA` and `pxB` their sizes on screen. Neither ends up under `minPx`; when the two are
 * already too small for that, nothing moves. The pair keeps its total weight, so no other column or
 * block changes size.
 */
export function splitPair(a, b, pxA, pxB, deltaPx, minPx) {
	const totalPx = pxA + pxB;
	if (totalPx < 2 * minPx || totalPx <= 0) {
		return [a, b];
	}
	const nextPxA = Math.min(Math.max(pxA + deltaPx, minPx), totalPx - minPx);
	const total = a + b;
	const nextA = round(total * nextPxA / totalPx);
	return [nextA, round(total - nextA)];
}

/** The layout with columns `index` and `index + 1` at weights `a` and `b`. */
export function withColumnSizes(layout, index, a, b) {
	return {
		columns: layout.columns.map((column, c) => {
			if (c === index) {
				return {...column, size: a};
			}
			return c === index + 1 ? {...column, size: b} : column;
		})
	};
}

/** The layout with blocks `index` and `index + 1` of column `column` at weights `a` and `b`. */
export function withBlockSizes(layout, column, index, a, b) {
	return {
		columns: layout.columns.map((current, c) => (c !== column ? current : {
			...current,
			blocks: current.blocks.map((block, i) => {
				if (i === index) {
					return {...block, size: a};
				}
				return i === index + 1 ? {...block, size: b} : block;
			})
		}))
	};
}

/** The narrowest a column gets under a splitter. */
export const MIN_COLUMN_PX = 300;

/** The lowest a block gets under a splitter: its title bar and a few lines. */
export const MIN_BLOCK_PX = 120;

/**
 * The layout after splitter `splitter` (an item of `geometry(layout).splitters`) moved `deltaPx`
 * right or down, in a dashboard of `width` x `height` pixels.
 */
export function resizeAt(layout, splitter, deltaPx, width, height) {
	if (splitter.kind === 'columns') {
		const columns = layout.columns;
		const free = width - (columns.length - 1) * GAP_PX;
		const total = sum(columns.map(column => column.size));
		const a = columns[splitter.index].size;
		const b = columns[splitter.index + 1].size;
		const [nextA, nextB] = splitPair(a, b, free * a / total, free * b / total, deltaPx, MIN_COLUMN_PX);
		return withColumnSizes(layout, splitter.index, nextA, nextB);
	}
	const blocks = layout.columns[splitter.column].blocks;
	const free = height - (blocks.length - 1) * GAP_PX;
	const total = sum(blocks.map(block => block.size));
	const a = blocks[splitter.index].size;
	const b = blocks[splitter.index + 1].size;
	const [nextA, nextB] = splitPair(a, b, free * a / total, free * b / total, deltaPx, MIN_BLOCK_PX);
	return withBlockSizes(layout, splitter.column, splitter.index, nextA, nextB);
}

/** Start and length of each item along one axis, as fractions of the space left after the gaps. */
function spans(weights) {
	const total = sum(weights);
	let start = 0;
	return weights.map(weight => {
		const span = {start, length: weight / total};
		start += weight / total;
		return span;
	});
}

/**
 * Where each block and each splitter sits, as fractions plus gap counts, so the caller can turn
 * them into CSS (`calc` with percentages) or pixels without measuring twice.
 *
 * A placed item is `{x, w, y, h}`; each of them is `{f, g}`: a fraction of the free space (the
 * container less its gaps) plus `g` gaps.
 */
export function geometry(layout) {
	const columns = layout.columns;
	const columnGaps = columns.length - 1;
	const columnSpans = spans(columns.map(column => column.size));
	const tiles = {};
	const splitters = [];
	columns.forEach((column, c) => {
		const x = {f: columnSpans[c].start, g: c, of: columnGaps};
		const w = {f: columnSpans[c].length, g: 0, of: columnGaps};
		const rowGaps = column.blocks.length - 1;
		const rowSpans = spans(column.blocks.map(block => block.size));
		column.blocks.forEach((block, b) => {
			tiles[block.id] = {
				column: c,
				index: b,
				x,
				w,
				y: {f: rowSpans[b].start, g: b, of: rowGaps},
				h: {f: rowSpans[b].length, g: 0, of: rowGaps}
			};
			if (b > 0) {
				splitters.push({
					kind: 'blocks',
					column: c,
					index: b - 1,
					x,
					w,
					y: {f: rowSpans[b].start, g: b - 1, of: rowGaps},
					h: {f: 0, g: 1, of: rowGaps}
				});
			}
		});
		if (c > 0) {
			splitters.push({
				kind: 'columns',
				index: c - 1,
				x: {f: columnSpans[c].start, g: c - 1, of: columnGaps},
				w: {f: 0, g: 1, of: columnGaps},
				y: {f: 0, g: 0, of: 0},
				h: {f: 1, g: 0, of: 0}
			});
		}
	});
	return {tiles, splitters};
}

/** A measure of `geometry` as a CSS length: the fraction of the free space plus its gaps. */
export function cssLength({f, g, of}) {
	return `calc((100% - ${of * GAP_PX}px) * ${f} + ${g * GAP_PX}px)`;
}

/** A measure of `geometry` in pixels, inside a container `total` pixels long. */
export function pxLength({f, g, of}, total) {
	return (total - of * GAP_PX) * f + g * GAP_PX;
}

/** The rectangle of each block in pixels, inside a container of `width` x `height`. */
export function tileRects(layout, width, height) {
	const {tiles} = geometry(layout);
	return Object.fromEntries(Object.entries(tiles).map(([id, tile]) => [id, {
		column: tile.column,
		index: tile.index,
		left: pxLength(tile.x, width),
		top: pxLength(tile.y, height),
		width: pxLength(tile.w, width),
		height: pxLength(tile.h, height)
	}]));
}

/**
 * Where block `id` would land if dropped at `(x, y)`, pixels from the top left of the dashboard, or
 * `null` for a drop that would change nothing.
 *
 * The edges open a new column, while the layout has room for one. Over a block, the top and bottom
 * quarters insert above or below it and the middle swaps the two. A pointer in a gap counts for the
 * nearest column and block. The test runs on the layout as it was when the drag began, so the
 * target never flickers between two answers while the pointer stands still.
 */
export function dropTargetAt(layout, id, x, y, width, height) {
	if (!(width > 0) || !(height > 0)) {
		return null;
	}
	const columns = layout.columns;
	const keep = target => (sameLayout(moveBlock(layout, id, target), layout) ? null : target);
	if (columns.length < MAX_COLUMNS) {
		if (x < EDGE_PX) {
			return keep({kind: 'column', index: 0});
		}
		if (x > width - EDGE_PX) {
			return keep({kind: 'column', index: columns.length});
		}
	}
	const rects = Object.entries(tileRects(layout, width, height));
	const nearest = (candidates, value, start, length) => candidates.reduce((best, candidate) => {
		const distance = Math.max(start(candidate) - value, value - start(candidate) - length(candidate), 0);
		return best === null || distance < best.distance ? {candidate, distance} : best;
	}, null).candidate;
	const columnRects = columns.map((_, c) => rects.find(([, rect]) => rect.column === c && rect.index === 0)[1]);
	const column = columnRects.indexOf(nearest(columnRects, x, rect => rect.left, rect => rect.width));
	const inColumn = rects.filter(([, rect]) => rect.column === column);
	const [overId, over] = nearest(inColumn, y, ([, rect]) => rect.top, ([, rect]) => rect.height);
	const share = (y - over.top) / over.height;
	if (share < INSERT_BAND) {
		return keep({kind: 'insert', column, index: over.index});
	}
	if (share > 1 - INSERT_BAND) {
		return keep({kind: 'insert', column, index: over.index + 1});
	}
	return overId === id ? null : {kind: 'swap', id: overId};
}
