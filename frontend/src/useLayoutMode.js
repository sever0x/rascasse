import {useSyncExternalStore} from 'react';

// A screen this wide holds the panels side by side and lets the viewer arrange them.
const WIDE = '(min-width: 1100px)';

// A screen this narrow shows one panel at a time, under a row of tabs.
const NARROW = '(max-width: 759.98px)';

const hasMatchMedia = () => typeof window !== 'undefined' && typeof window.matchMedia === 'function';

function currentMode() {
	if (!hasMatchMedia() || window.matchMedia(WIDE).matches) {
		return 'tiling';
	}
	return window.matchMedia(NARROW).matches ? 'tabs' : 'stack';
}

function subscribe(onChange) {
	if (!hasMatchMedia()) {
		return () => {};
	}
	const lists = [WIDE, NARROW].map(query => window.matchMedia(query));
	lists.forEach(list => list.addEventListener('change', onChange));
	return () => lists.forEach(list => list.removeEventListener('change', onChange));
}

/**
 * How the dashboard arranges its panels on this screen: `tiling` (side by side, movable), `stack`
 * (one under another) or `tabs` (one at a time). A browser without `matchMedia`, such as the test
 * DOM, gets `tiling`.
 */
export function useLayoutMode() {
	return useSyncExternalStore(subscribe, currentMode, () => 'tiling');
}
