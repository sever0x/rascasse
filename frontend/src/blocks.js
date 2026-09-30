/**
 * The blocks of the dashboard and where each one sits until the viewer moves it. Data only: the
 * layout component reads it, and each block claims its id here.
 *
 * `track-map` is reserved for the track map; it has no place in the default layout yet.
 */
export const BLOCK_IDS = {
	SESSION_HEADER: 'session-header',
	TIMING_TOWER: 'timing-tower',
	RACE_CONTROL_FEED: 'race-control-feed',
	TEAM_RADIO: 'team-radio',
	RESULTS: 'results',
	TRACK_MAP: 'track-map'
};

/** Columns of the grid that `DEFAULT_LAYOUT` is laid out on. */
export const GRID_COLUMNS = 12;

/** One `{i, x, y, w, h}` item per block, in `react-grid-layout` grid units. */
export const DEFAULT_LAYOUT = [
	{i: BLOCK_IDS.SESSION_HEADER, x: 0, y: 0, w: 12, h: 2},
	{i: BLOCK_IDS.TIMING_TOWER, x: 0, y: 2, w: 7, h: 16},
	{i: BLOCK_IDS.RACE_CONTROL_FEED, x: 7, y: 2, w: 5, h: 8},
	{i: BLOCK_IDS.TEAM_RADIO, x: 7, y: 10, w: 5, h: 4},
	{i: BLOCK_IDS.RESULTS, x: 7, y: 14, w: 5, h: 4}
];
