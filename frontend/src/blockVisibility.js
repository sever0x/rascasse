import {createContext, useContext, useSyncExternalStore} from 'react';

/**
 * Whether the layout shows a block: `false` for a panel on a phone tab the viewer is not on. Every
 * block stays mounted in every arrangement (the radio keeps playing on another tab), so a block that
 * costs something while seen asks this instead of relying on being unmounted.
 */
export const BlockShownContext = createContext(true);

function subscribe(onChange) {
	document.addEventListener('visibilitychange', onChange);
	return () => document.removeEventListener('visibilitychange', onChange);
}

const pageShown = () => document.visibilityState !== 'hidden';

/**
 * Whether the viewer can see this block now: the layout shows it and the browser tab is in front.
 * A block opens its own connection only while this holds.
 */
export function useBlockVisible() {
	const shown = useContext(BlockShownContext);
	const page = useSyncExternalStore(subscribe, pageShown, () => true);
	return shown && page;
}
