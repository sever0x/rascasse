import {describe, it, expect, vi, beforeEach, afterEach} from 'vitest';
import {fireEvent, render, screen} from '@testing-library/react';
import DashboardLayout from './DashboardLayout.jsx';
import {DEFAULT_LAYOUT, LAYOUT_BLOCKS} from './blocks.js';
import {moveBlock} from './layoutModel.js';

const KEY = 'f1.layout.v2';

const BLOCKS = Object.fromEntries(LAYOUT_BLOCKS.map(id => [id, <span data-testid={`block-${id}`}>{id}</span>]));

// jsdom lays nothing out, so every element measures 0 x 0. The dashboard reads its own box to turn
// pointer positions into drop targets; this box is 1208 x 816, which leaves 1200 x 800 after gaps:
// the left column 696 wide, the right one from 704.
function measured() {
	vi.spyOn(HTMLElement.prototype, 'getBoundingClientRect').mockReturnValue({
		left: 0, top: 0, right: 1208, bottom: 816, width: 1208, height: 816, x: 0, y: 0, toJSON: () => ({})
	});
}

const tile = id => document.querySelector(`[data-tile="${id}"]`);
const head = id => tile(id).querySelector('.tile-head');
const slot = id => [Number(tile(id).dataset.column), Number(tile(id).dataset.index)];
const saved = () => JSON.parse(localStorage.getItem(KEY));

function drag(id, to, {release = true} = {}) {
	fireEvent.pointerDown(head(id), {pointerId: 1, button: 0, clientX: 100, clientY: 10});
	fireEvent.pointerMove(head(id), {pointerId: 1, clientX: to.x, clientY: to.y});
	if (release) {
		fireEvent.pointerUp(head(id), {pointerId: 1, clientX: to.x, clientY: to.y});
	}
}

describe('DashboardLayout', () => {
	beforeEach(() => {
		localStorage.clear();
	});

	afterEach(() => {
		vi.restoreAllMocks();
	});

	it('rendersEveryBlockInItsDefaultSlotUnderItsTitle', () => {
		render(<DashboardLayout blocks={BLOCKS}/>);

		DEFAULT_LAYOUT.columns.forEach((column, c) => column.blocks.forEach((block, index) => {
			expect(screen.queryByTestId(`block-${block.id}`), block.id).not.toBeNull();
			expect(slot(block.id), block.id).toEqual([c, index]);
		}));
		expect(screen.queryByRole('heading', {name: 'Timing tower'})).not.toBeNull();
		expect(screen.queryByRole('heading', {name: 'Track map'})).not.toBeNull();
	});

	it('placesEveryTileByStyle', () => {
		render(<DashboardLayout blocks={BLOCKS}/>);

		expect(tile('timing-tower').style.left).toContain('calc(');
		expect(tile('timing-tower').style.height).toContain('calc(');
	});

	it('readsTheSavedLayoutOnMount', () => {
		localStorage.setItem(KEY, JSON.stringify(moveBlock(DEFAULT_LAYOUT, 'timing-tower', {kind: 'swap', id: 'results'})));

		render(<DashboardLayout blocks={BLOCKS}/>);

		expect(slot('results')).toEqual([0, 0]);
		expect(slot('timing-tower')).toEqual([1, 2]);
	});

	it('droppingOnTheMiddleOfAPanelSwapsTheTwoAndSavesTheLayout', () => {
		measured();
		render(<DashboardLayout blocks={BLOCKS}/>);

		drag('timing-tower', {x: 900, y: 160}, {release: false});
		expect(tile('track-map').classList.contains('is-swap-target')).toBe(true);
		expect(tile('timing-tower').classList.contains('is-lifted')).toBe(true);
		fireEvent.pointerUp(head('timing-tower'), {pointerId: 1, clientX: 900, clientY: 160});

		expect(slot('timing-tower')).toEqual([1, 0]);
		expect(slot('track-map')).toEqual([0, 0]);
		expect(saved()).toEqual(moveBlock(DEFAULT_LAYOUT, 'timing-tower', {kind: 'swap', id: 'track-map'}));
		expect(tile('track-map').classList.contains('is-swap-target')).toBe(false);
	});

	it('droppingNearTheTopOfAPanelInsertsAboveIt', () => {
		measured();
		render(<DashboardLayout blocks={BLOCKS}/>);

		drag('team-radio', {x: 900, y: 20}, {release: false});
		expect(document.querySelector('.drop-mark-row')).not.toBeNull();
		fireEvent.pointerUp(head('team-radio'), {pointerId: 1, clientX: 900, clientY: 20});

		expect(slot('team-radio')).toEqual([1, 0]);
		expect(slot('track-map')).toEqual([1, 1]);
		expect(slot('timing-tower')).toEqual([0, 0]);
	});

	it('aPanelKeepsItsElementWhenItChangesColumn', () => {
		measured();
		render(<DashboardLayout blocks={BLOCKS}/>);
		const before = screen.getByTestId('block-team-radio');

		drag('team-radio', {x: 900, y: 20});

		expect(slot('team-radio')).toEqual([1, 0]);
		expect(screen.getByTestId('block-team-radio')).toBe(before);
	});

	it('aClickWithoutMovementMovesNothing', () => {
		measured();
		render(<DashboardLayout blocks={BLOCKS}/>);

		drag('timing-tower', {x: 101, y: 11});

		expect(slot('timing-tower')).toEqual([0, 0]);
		expect(localStorage.getItem(KEY)).toBeNull();
	});

	it('escapeCancelsADrag', () => {
		measured();
		render(<DashboardLayout blocks={BLOCKS}/>);

		drag('timing-tower', {x: 900, y: 160}, {release: false});
		fireEvent.keyDown(window, {key: 'Escape'});
		fireEvent.pointerUp(head('timing-tower'), {pointerId: 1, clientX: 900, clientY: 160});

		expect(slot('timing-tower')).toEqual([0, 0]);
		expect(document.querySelector('.is-swap-target')).toBeNull();
		expect(localStorage.getItem(KEY)).toBeNull();
	});

	it('arrowKeysOnASplitterResizeTheNeighboursAndSave', () => {
		measured();
		render(<DashboardLayout blocks={BLOCKS}/>);

		fireEvent.keyDown(screen.getByRole('separator', {name: 'Resize columns'}), {key: 'ArrowRight'});

		const sizes = saved().columns.map(column => column.size);
		expect(sizes[0]).toBeGreaterThan(58);
		expect(sizes[0] + sizes[1]).toBeCloseTo(100, 5);
	});

	it('draggingASplitterResizesAndSavesOnRelease', () => {
		measured();
		render(<DashboardLayout blocks={BLOCKS}/>);
		const splitter = screen.getAllByRole('separator', {name: 'Resize panels'})[0];

		fireEvent.pointerDown(splitter, {pointerId: 2, button: 0, clientX: 300, clientY: 590});
		fireEvent.pointerMove(splitter, {pointerId: 2, clientX: 300, clientY: 490});
		expect(localStorage.getItem(KEY)).toBeNull();
		fireEvent.pointerUp(splitter, {pointerId: 2, clientX: 300, clientY: 490});

		const [tower, radio] = saved().columns[0].blocks.map(block => block.size);
		expect(tower).toBeLessThan(74);
		expect(tower + radio).toBeCloseTo(100, 5);
	});

	it('resetButtonClearsStorageAndRestoresTheDefaultLayout', () => {
		localStorage.setItem(KEY, JSON.stringify(moveBlock(DEFAULT_LAYOUT, 'timing-tower', {kind: 'swap', id: 'results'})));
		render(<DashboardLayout blocks={BLOCKS}/>);

		fireEvent.click(screen.getByRole('button', {name: 'Reset layout'}));

		expect(localStorage.getItem(KEY)).toBeNull();
		expect(slot('timing-tower')).toEqual([0, 0]);
	});

	it('throwingStorageDoesNotCrashThePage', () => {
		measured();
		const denied = () => {
			throw new DOMException('storage is disabled', 'SecurityError');
		};
		vi.spyOn(Storage.prototype, 'getItem').mockImplementation(denied);
		vi.spyOn(Storage.prototype, 'setItem').mockImplementation(denied);
		vi.spyOn(Storage.prototype, 'removeItem').mockImplementation(denied);

		render(<DashboardLayout blocks={BLOCKS}/>);
		drag('timing-tower', {x: 900, y: 160});
		expect(slot('timing-tower')).toEqual([1, 0]);
		fireEvent.click(screen.getByRole('button', {name: 'Reset layout'}));

		expect(slot('timing-tower')).toEqual([0, 0]);
	});

	describe('on a phone', () => {
		beforeEach(() => {
			vi.stubGlobal('matchMedia', query => ({
				matches: query.includes('max-width'),
				media: query,
				addEventListener: () => {},
				removeEventListener: () => {}
			}));
		});

		afterEach(() => {
			vi.unstubAllGlobals();
		});

		it('showsOnePanelAtATimeUnderTabs', () => {
			render(<DashboardLayout blocks={BLOCKS}/>);

			expect(screen.queryByRole('button', {name: 'Reset layout'})).toBeNull();
			expect(screen.queryAllByRole('separator')).toHaveLength(0);
			expect(tile('timing-tower').classList.contains('is-hidden')).toBe(false);
			expect(tile('team-radio').classList.contains('is-hidden')).toBe(true);

			fireEvent.click(screen.getByRole('tab', {name: 'Team radio'}));

			expect(tile('team-radio').classList.contains('is-hidden')).toBe(false);
			expect(tile('timing-tower').classList.contains('is-hidden')).toBe(true);
			expect(screen.getByRole('tab', {name: 'Team radio'}).getAttribute('aria-selected')).toBe('true');
		});

		it('keepsEveryPanelMountedSoTheRadioPlaysOnAnotherTab', () => {
			render(<DashboardLayout blocks={BLOCKS}/>);

			for (const id of LAYOUT_BLOCKS) {
				expect(screen.queryByTestId(`block-${id}`), id).not.toBeNull();
			}
		});
	});
});
