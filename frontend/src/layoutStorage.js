import {DEFAULT_LAYOUT} from './blocks.js';

/**
 * Where the viewer's layout lives. The version is in the key, not in the value: a layout written
 * for another set of blocks sits under another key and is never read as this one.
 */
export const LAYOUT_STORAGE_KEY = 'f1.layout.v1';

const FIELDS = ['x', 'y', 'w', 'h'];

// The library adds its own fields to every item (moved, static, min and max sizes). Only the place
// and the size are the viewer's choice, so only those are stored and compared.
const placeOf = item => ({i: item.i, x: item.x, y: item.y, w: item.w, h: item.h});

/** The layout with only the place and the size of each item. */
export const placesOf = layout => layout.map(placeOf);

const isItem = item => item !== null && typeof item === 'object' && typeof item.i === 'string'
	&& FIELDS.every(field => Number.isInteger(item[field]));

/**
 * The layout saved by this browser, or the default one.
 *
 * Anything short of a clean saved layout gives the default rather than an error: storage that
 * throws (a private window, blocked site data), text that is not JSON, JSON that is not a list of
 * items. A saved item for a block that no longer exists is dropped, and a block the saved layout
 * does not hold takes its default place, so every block has exactly one item.
 */
export function readLayout() {
	let saved;
	try {
		saved = JSON.parse(localStorage.getItem(LAYOUT_STORAGE_KEY));
	} catch {
		return DEFAULT_LAYOUT;
	}
	if (!Array.isArray(saved) || !saved.every(isItem)) {
		return DEFAULT_LAYOUT;
	}
	const byId = new Map(saved.map(item => [item.i, placeOf(item)]));
	return DEFAULT_LAYOUT.map(item => byId.get(item.i) ?? item);
}

/** Stores the place and size of every item. A storage that throws loses the layout, not the page. */
export function writeLayout(layout) {
	try {
		localStorage.setItem(LAYOUT_STORAGE_KEY, JSON.stringify(placesOf(layout)));
	} catch {
		// The layout stays on screen; it only does not survive a reload.
	}
}

/** Removes the saved layout, so the next read gives the default. */
export function clearLayout() {
	try {
		localStorage.removeItem(LAYOUT_STORAGE_KEY);
	} catch {
		// A storage that cannot remove could not be read either, so the next read gives the default.
	}
}

/** Whether two layouts put every block in the same place at the same size, in any item order. */
export function samePlaces(a, b) {
	const key = layout => JSON.stringify(placesOf(layout).sort((p, q) => p.i.localeCompare(q.i)));
	return key(a) === key(b);
}
