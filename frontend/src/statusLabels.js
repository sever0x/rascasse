/**
 * One English text per broadcast or connection status, named once so no other file spells a
 * status out again. `reconnecting` and `not-found` come from the live stream's own states; the
 * rest mirror the broadcast phases already used in the REST status field.
 */
export const STATUS_LABEL = {
	starting: 'broadcast starting',
	live: 'on air',
	finished: 'broadcast finished',
	stopped: 'broadcast stopped',
	failed: 'broadcast failed',
	unavailable: 'replay unavailable',
	reconnecting: 'reconnecting',
	'not-found': 'no such session'
};
