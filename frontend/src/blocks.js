/**
 * The blocks of the dashboard and where each one sits until the viewer moves it. Data only: the
 * layout component reads it, and each block claims its id here.
 *
 * The session header is a block of the page but not of the layout: it stays above the panels and
 * never moves. `track-map` holds a placeholder until the map is built.
 */
export const BLOCK_IDS = {
	SESSION_HEADER: 'session-header',
	TIMING_TOWER: 'timing-tower',
	RACE_CONTROL_FEED: 'race-control-feed',
	TEAM_RADIO: 'team-radio',
	RESULTS: 'results',
	TRACK_MAP: 'track-map'
};

/** The title on the panel of each block, and on its tab on a phone. */
export const BLOCK_TITLES = {
	[BLOCK_IDS.TIMING_TOWER]: 'Timing tower',
	[BLOCK_IDS.TRACK_MAP]: 'Track map',
	[BLOCK_IDS.RACE_CONTROL_FEED]: 'Race control',
	[BLOCK_IDS.TEAM_RADIO]: 'Team radio',
	[BLOCK_IDS.RESULTS]: 'Results'
};

/**
 * The blocks the layout places, in the order a narrow screen stacks them. The order is also the
 * order of the panels in the document, which never changes: a moved panel changes its place on
 * screen, not its place in the tree, so React never mounts it again.
 */
export const LAYOUT_BLOCKS = [
	BLOCK_IDS.TIMING_TOWER,
	BLOCK_IDS.TRACK_MAP,
	BLOCK_IDS.RACE_CONTROL_FEED,
	BLOCK_IDS.TEAM_RADIO,
	BLOCK_IDS.RESULTS
];

/** The most columns the viewer can split the dashboard into. */
export const MAX_COLUMNS = 3;

/**
 * Columns from left to right, each a stack of blocks from top to bottom. A `size` is a weight, not a
 * unit: a column takes its share of the width, a block its share of the column's height.
 *
 * The track map gets about half of the right column, so its panel is nearer a square than a strip:
 * a track drawn to fit a short wide panel leaves most of it empty. The results, a wide table read
 * after the session, sit under the tower.
 */
export const DEFAULT_LAYOUT = {
	columns: [
		{
			size: 58,
			blocks: [
				{id: BLOCK_IDS.TIMING_TOWER, size: 72},
				{id: BLOCK_IDS.RESULTS, size: 28}
			]
		},
		{
			size: 42,
			blocks: [
				{id: BLOCK_IDS.TRACK_MAP, size: 48},
				{id: BLOCK_IDS.RACE_CONTROL_FEED, size: 32},
				{id: BLOCK_IDS.TEAM_RADIO, size: 20}
			]
		}
	]
};
