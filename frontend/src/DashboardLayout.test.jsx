import {describe, it, expect, vi, beforeEach, afterEach} from 'vitest';
import {act, fireEvent, render, screen} from '@testing-library/react';
import DashboardLayout from './DashboardLayout.jsx';
import {DEFAULT_LAYOUT} from './blocks.js';

// jsdom has no layout: every getBoundingClientRect() is zero, so the real grid cannot drag, and the
// real width hook would measure 0. The mock stands in for both and hands the test the props the
// component passed, so the test calls onLayoutChange the way the library would after a drag.
const grid = vi.hoisted(() => ({props: null}));

vi.mock('react-grid-layout', () => ({
	GridLayout: props => {
		grid.props = props;
		return (
			<div data-testid="grid" data-layout={JSON.stringify(props.layout)} data-width={props.width}>
				{props.children}
			</div>
		);
	},
	useContainerWidth: () => ({width: 1200, containerRef: {current: null}, mounted: true, measureWidth: () => {}})
}));

const BLOCKS = Object.fromEntries(DEFAULT_LAYOUT.map(item => [item.i, <span data-testid={`block-${item.i}`}>{item.i}</span>]));

const MOVED = DEFAULT_LAYOUT.map(item => item.i === 'timing-tower' ? {...item, x: 5, w: 7} : item);

// The library reports its own copy of the layout, with its bookkeeping fields on every item.
const asReported = layout => layout.map(item => ({...item, moved: false, static: false}));

const gridLayout = () => JSON.parse(screen.getByTestId('grid').dataset.layout ?? 'null');

describe('DashboardLayout', () => {
	beforeEach(() => {
		localStorage.clear();
		grid.props = null;
	});

	afterEach(() => {
		vi.restoreAllMocks();
	});

	it('rendersEveryBlockFromTheDefaultList', () => {
		render(<DashboardLayout blocks={BLOCKS}/>);

		for (const item of DEFAULT_LAYOUT) {
			expect(screen.queryByTestId(`block-${item.i}`), item.i).not.toBeNull();
		}
		expect(gridLayout()).toEqual(DEFAULT_LAYOUT);
	});

	it('passesTheMeasuredWidthToTheGrid', () => {
		render(<DashboardLayout blocks={BLOCKS}/>);

		expect(screen.getByTestId('grid').dataset.width).toBe('1200');
	});

	it('readsTheSavedLayoutOnMount', () => {
		localStorage.setItem('f1.layout.v1', JSON.stringify(MOVED));

		render(<DashboardLayout blocks={BLOCKS}/>);

		expect(gridLayout()).toEqual(MOVED);
	});

	it('onLayoutChangeFromTheLibraryIsPersisted', () => {
		render(<DashboardLayout blocks={BLOCKS}/>);

		act(() => grid.props?.onLayoutChange?.(asReported(MOVED)));

		expect(JSON.parse(localStorage.getItem('f1.layout.v1'))).toEqual(MOVED);
		expect(gridLayout()).toEqual(MOVED);
	});

	it('anUnchangedLayoutFromTheLibraryWritesNothing', () => {
		render(<DashboardLayout blocks={BLOCKS}/>);

		act(() => grid.props?.onLayoutChange?.(asReported(DEFAULT_LAYOUT)));

		expect(localStorage.getItem('f1.layout.v1')).toBeNull();
	});

	it('resetButtonClearsStorageAndRestoresDefaultLayout', () => {
		localStorage.setItem('f1.layout.v1', JSON.stringify(MOVED));
		render(<DashboardLayout blocks={BLOCKS}/>);

		fireEvent.click(screen.getByRole('button', {name: 'Reset layout'}));

		expect(localStorage.getItem('f1.layout.v1')).toBeNull();
		expect(gridLayout()).toEqual(DEFAULT_LAYOUT);

		// The library answers a new layout prop with onLayoutChange; that echo must not bring the key back.
		act(() => grid.props?.onLayoutChange?.(asReported(DEFAULT_LAYOUT)));

		expect(localStorage.getItem('f1.layout.v1')).toBeNull();
	});

	it('corruptStorageDoesNotCrashThePage', () => {
		localStorage.setItem('f1.layout.v1', '[{"i":');

		render(<DashboardLayout blocks={BLOCKS}/>);

		expect(screen.queryByTestId('block-timing-tower')).not.toBeNull();
		expect(gridLayout()).toEqual(DEFAULT_LAYOUT);
	});

	it('throwingStorageDoesNotCrashThePage', () => {
		const denied = () => {
			throw new DOMException('storage is disabled', 'SecurityError');
		};
		vi.spyOn(Storage.prototype, 'getItem').mockImplementation(denied);
		vi.spyOn(Storage.prototype, 'setItem').mockImplementation(denied);
		vi.spyOn(Storage.prototype, 'removeItem').mockImplementation(denied);

		render(<DashboardLayout blocks={BLOCKS}/>);
		act(() => grid.props?.onLayoutChange?.(asReported(MOVED)));
		fireEvent.click(screen.getByRole('button', {name: 'Reset layout'}));

		expect(screen.queryByTestId('block-timing-tower')).not.toBeNull();
		expect(gridLayout()).toEqual(DEFAULT_LAYOUT);
	});
});
