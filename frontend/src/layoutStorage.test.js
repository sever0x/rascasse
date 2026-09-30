import {describe, it, expect, vi, beforeEach, afterEach} from 'vitest';
import {LAYOUT_STORAGE_KEY, clearLayout, readLayout, writeLayout} from './layoutStorage.js';
import {DEFAULT_LAYOUT} from './blocks.js';

const MOVED = DEFAULT_LAYOUT.map(item => item.i === 'timing-tower' ? {...item, x: 5, w: 7} : item);

describe('layoutStorage', () => {
	beforeEach(() => {
		localStorage.clear();
	});

	afterEach(() => {
		vi.restoreAllMocks();
	});

	it('usesTheV1Key', () => {
		expect(LAYOUT_STORAGE_KEY).toBe('f1.layout.v1');
	});

	it('readsAPreviouslySavedLayout', () => {
		writeLayout(MOVED);

		expect(localStorage.getItem('f1.layout.v1')).not.toBeNull();
		expect(readLayout()).toEqual(MOVED);
	});

	it('nothingSavedGivesTheDefaultLayout', () => {
		expect(readLayout()).toEqual(DEFAULT_LAYOUT);
	});

	it('corruptJsonGivesTheDefaultLayout', () => {
		localStorage.setItem('f1.layout.v1', '[{"i":"timing-tower",');

		expect(readLayout()).toEqual(DEFAULT_LAYOUT);
	});

	it('jsonThatIsNotALayoutGivesTheDefaultLayout', () => {
		for (const text of ['{"i":"timing-tower"}', '[{"i":"timing-tower","x":"left"}]', 'null', '42']) {
			localStorage.setItem('f1.layout.v1', text);

			expect(readLayout(), text).toEqual(DEFAULT_LAYOUT);
		}
	});

	it('wrongVersionKeyGivesTheDefaultLayout', () => {
		localStorage.setItem('f1.layout.v2', JSON.stringify(MOVED));

		expect(readLayout()).toEqual(DEFAULT_LAYOUT);
	});

	it('savedLayoutDropsUnknownBlocksAndGivesMissingBlocksTheirDefaultPlace', () => {
		const saved = [
			...MOVED.filter(item => item.i !== 'results'),
			{i: 'no-such-block', x: 0, y: 40, w: 2, h: 2}
		];
		localStorage.setItem('f1.layout.v1', JSON.stringify(saved));

		const layout = readLayout();

		expect(layout.map(item => item.i).sort()).toEqual(DEFAULT_LAYOUT.map(item => item.i).sort());
		expect(layout.find(item => item.i === 'timing-tower')).toEqual({i: 'timing-tower', x: 5, y: 2, w: 7, h: 16});
		expect(layout.find(item => item.i === 'results')).toEqual(DEFAULT_LAYOUT.find(item => item.i === 'results'));
	});

	it('writeKeepsOnlyThePlaceAndTheSize', () => {
		writeLayout(MOVED.map(item => ({...item, moved: false, static: false, minW: 2})));

		expect(JSON.parse(localStorage.getItem('f1.layout.v1'))).toEqual(MOVED);
	});

	it('clearRemovesTheKey', () => {
		writeLayout(MOVED);

		clearLayout();

		expect(localStorage.getItem('f1.layout.v1')).toBeNull();
	});

	it('writeAndReadThrowingDoNotEscapeTheFunction', () => {
		const denied = () => {
			throw new DOMException('storage is disabled', 'SecurityError');
		};
		vi.spyOn(Storage.prototype, 'getItem').mockImplementation(denied);
		vi.spyOn(Storage.prototype, 'setItem').mockImplementation(denied);
		vi.spyOn(Storage.prototype, 'removeItem').mockImplementation(denied);

		let layout;
		expect(() => {
			layout = readLayout();
		}).not.toThrow();
		expect(layout).toEqual(DEFAULT_LAYOUT);
		expect(() => writeLayout(MOVED)).not.toThrow();
		expect(() => clearLayout()).not.toThrow();
		expect(Storage.prototype.setItem).toHaveBeenCalled();
	});
});
