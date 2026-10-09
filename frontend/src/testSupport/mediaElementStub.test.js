import {describe, it, expect, afterEach} from 'vitest';
import {installMediaElementStub} from './mediaElementStub.js';

const CLIP = 'https://livetiming.formula1.com/static/2023/2023-05-28_Monaco_Grand_Prix/2023-05-28_Race/TeamRadio/MAXVER01_1_20230528_150306.mp3';

describe('mediaElementStub', () => {
	let stub;

	afterEach(() => {
		stub?.restore();
		stub = undefined;
	});

	it('recordsPlayWithTheSourceOfTheElement', async () => {
		stub = installMediaElementStub();
		const audio = document.createElement('audio');
		audio.src = CLIP;

		await audio.play();

		expect(stub.play).toHaveBeenCalledWith(CLIP);
	});

	it('recordsPauseAndLoadInCallOrder', () => {
		stub = installMediaElementStub();
		const first = new Audio(CLIP);
		const second = new Audio(`${CLIP}?second`);

		first.pause();
		second.load();

		expect(stub.pause).toHaveBeenCalledWith(CLIP);
		expect(stub.load).toHaveBeenCalledWith(`${CLIP}?second`);
		expect(stub.pause.mock.invocationCallOrder[0]).toBeLessThan(stub.load.mock.invocationCallOrder[0]);
	});

	it('restoreGivesBackTheJsdomMethods', () => {
		const original = window.HTMLMediaElement.prototype.play;
		stub = installMediaElementStub();

		expect(window.HTMLMediaElement.prototype.play).not.toBe(original);
		stub.restore();
		stub = undefined;

		expect(window.HTMLMediaElement.prototype.play).toBe(original);
	});
});
