import {describe, it, expect, vi, beforeEach, afterEach} from 'vitest';
import {LAYOUT_STORAGE_KEY, clearLayout, readLayout, writeLayout} from './layoutStorage.js';
import {DEFAULT_LAYOUT} from './blocks.js';
import {moveBlock} from './layoutModel.js';

const MOVED = moveBlock(DEFAULT_LAYOUT, 'timing-tower', {kind: 'swap', id: 'track-map'});

describe('layoutStorage', () => {
	beforeEach(() => {
		localStorage.clear();
	});

	afterEach(() => {
		vi.restoreAllMocks();
	});

	it('usesTheV2Key', () => {
		expect(LAYOUT_STORAGE_KEY).toBe('f1.layout.v2');
	});

	it('readsAPreviouslySavedLayout', () => {
		writeLayout(MOVED);

		expect(localStorage.getItem('f1.layout.v2')).not.toBeNull();
		expect(readLayout()).toEqual(MOVED);
	});

	it('nothingSavedGivesTheDefaultLayout', () => {
		expect(readLayout()).toEqual(DEFAULT_LAYOUT);
	});

	it('aV1GridIsNotReadAsALayout', () => {
		localStorage.setItem('f1.layout.v1', JSON.stringify([{i: 'timing-tower', x: 0, y: 0, w: 7, h: 16}]));

		expect(readLayout()).toEqual(DEFAULT_LAYOUT);
	});

	it('corruptJsonGivesTheDefaultLayout', () => {
		localStorage.setItem('f1.layout.v2', '{"columns":[');

		expect(readLayout()).toEqual(DEFAULT_LAYOUT);
	});

	it('jsonThatIsNotALayoutGivesTheDefaultLayout', () => {
		const texts = [
			'null', '42', '[]', '{"columns":[]}', '{"columns":"left"}',
			'{"columns":[{"size":-1,"blocks":[{"id":"timing-tower","size":1}]}]}',
			'{"columns":[{"size":1,"blocks":[{"id":"timing-tower","size":"tall"}]}]}'
		];
		for (const text of texts) {
			localStorage.setItem('f1.layout.v2', text);

			expect(readLayout(), text).toEqual(DEFAULT_LAYOUT);
		}
	});

	it('clearRemovesTheSavedLayout', () => {
		writeLayout(MOVED);

		clearLayout();

		expect(localStorage.getItem('f1.layout.v2')).toBeNull();
		expect(readLayout()).toEqual(DEFAULT_LAYOUT);
	});

	it('throwingStorageNeverThrows', () => {
		const denied = () => {
			throw new DOMException('storage is disabled', 'SecurityError');
		};
		vi.spyOn(Storage.prototype, 'getItem').mockImplementation(denied);
		vi.spyOn(Storage.prototype, 'setItem').mockImplementation(denied);
		vi.spyOn(Storage.prototype, 'removeItem').mockImplementation(denied);

		expect(readLayout()).toEqual(DEFAULT_LAYOUT);
		expect(() => writeLayout(MOVED)).not.toThrow();
		expect(() => clearLayout()).not.toThrow();
	});
});
