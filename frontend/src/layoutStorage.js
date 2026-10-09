import {DEFAULT_LAYOUT} from './blocks.js';
import {normalizeLayout} from './layoutModel.js';

/**
 * Where the viewer's layout lives. The version is in the key, not in the value: a layout written
 * for another set of blocks, or in another shape, sits under another key and is never read as this
 * one. `v1` held the grid of the old dashboard and is left alone.
 */
export const LAYOUT_STORAGE_KEY = 'f1.layout.v2';

/**
 * The layout saved by this browser, or the default one.
 *
 * Anything short of a readable saved layout gives the default rather than an error: storage that
 * throws (a private window, blocked site data), text that is not JSON, JSON that is not a layout.
 * `normalizeLayout` mends what an older build of the same shape left behind.
 */
export function readLayout() {
	try {
		return normalizeLayout(JSON.parse(localStorage.getItem(LAYOUT_STORAGE_KEY))) ?? DEFAULT_LAYOUT;
	} catch {
		return DEFAULT_LAYOUT;
	}
}

/** Stores the layout. A storage that throws loses the layout, not the page. */
export function writeLayout(layout) {
	try {
		localStorage.setItem(LAYOUT_STORAGE_KEY, JSON.stringify(layout));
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
