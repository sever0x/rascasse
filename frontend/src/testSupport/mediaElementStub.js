import {vi} from 'vitest';

/**
 * Replaces `play`, `pause` and `load` on `HTMLMediaElement.prototype` with spies, because jsdom does
 * not implement them. Each spy is called with the `src` of the element it ran on, so a test can
 * assert which clip played, and `mock.invocationCallOrder` says in which order.
 *
 * `play` resolves, as a browser that allows playback would. Call `restore()` in `afterEach`: the
 * patch is on the shared prototype, not on one element.
 */
export function installMediaElementStub() {
	const prototype = window.HTMLMediaElement.prototype;
	const original = {play: prototype.play, pause: prototype.pause, load: prototype.load};
	const play = vi.fn(() => Promise.resolve());
	const pause = vi.fn();
	const load = vi.fn();

	prototype.play = function () {
		return play(this.src);
	};
	prototype.pause = function () {
		pause(this.src);
	};
	prototype.load = function () {
		load(this.src);
	};

	return {
		play,
		pause,
		load,
		restore() {
			Object.assign(prototype, original);
		}
	};
}
