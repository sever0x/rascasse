import {afterEach, beforeEach, describe, expect, it} from 'vitest';
import {act, fireEvent, render, screen, within} from '@testing-library/react';
import RadioPanel from './RadioPanel.jsx';
import {installMediaElementStub} from './testSupport/mediaElementStub.js';

const ROWS = [
	{driverNumber: 1, code: 'VER', fullName: 'Max Verstappen', teamColour: '3671C6'},
	{driverNumber: 14, code: 'ALO', fullName: 'Fernando Alonso', teamColour: '358C75'},
	{driverNumber: 44, code: 'HAM', fullName: 'Lewis Hamilton', teamColour: '6CD3BF'}
];

function url(name) {
	return `https://livetiming.formula1.com/static/2023/radio/${name}.mp3`;
}

function clip(id, driverNumber, eventTime) {
	return {
		sessionKey: 9094,
		runId: '2026-09-30T10:00:00Z',
		id,
		eventTime,
		kind: 'TEAM_RADIO',
		lapNumber: null,
		driverNumbers: [driverNumber],
		message: null,
		flag: null,
		sector: null,
		position: null,
		recordingUrl: url(id),
		compound: null,
		tyreAgeAtStart: null
	};
}

function flag(id, eventTime, message) {
	return {...clip(id, null, eventTime), kind: 'FLAG', driverNumbers: [], recordingUrl: null, flag: 'CHEQUERED', message};
}

function audioOf(container) {
	return container.querySelector('audio');
}

function orderOf(spy, src) {
	const index = spy.mock.calls.findIndex(call => call[0] === src);
	return index < 0 ? Infinity : spy.mock.invocationCallOrder[index];
}

describe('RadioPanel', () => {
	let media;

	beforeEach(() => {
		media = installMediaElementStub();
	});

	afterEach(() => {
		media.restore();
	});

	it('beforeRadioOnNothingPlays', () => {
		const first = [clip('a', 1, '2023-05-28T13:00:00Z')];
		const {rerender} = render(<RadioPanel feed={first} rows={ROWS}/>);

		rerender(<RadioPanel feed={[...first, clip('b', 14, '2023-05-28T13:01:00Z')]} rows={ROWS}/>);

		expect(media.play).not.toHaveBeenCalled();
		expect(screen.queryByText('TEAM RADIO')).toBeNull();
	});

	it('queuePlaysClipsOneAfterAnotherInArrivalOrder', () => {
		const before = [clip('old', 44, '2023-05-28T12:59:00Z')];
		const {container, rerender} = render(<RadioPanel feed={before} rows={ROWS}/>);
		fireEvent.click(screen.getByRole('button', {name: 'Radio on'}));

		const withA = [...before, clip('a', 1, '2023-05-28T13:00:00Z')];
		rerender(<RadioPanel feed={withA} rows={ROWS}/>);
		const withB = [...withA, clip('b', 14, '2023-05-28T13:01:00Z')];
		rerender(<RadioPanel feed={withB} rows={ROWS}/>);

		expect(media.play.mock.calls).toEqual([[url('a')]]);

		act(() => fireEvent.ended(audioOf(container)));

		expect(media.play.mock.calls).toEqual([[url('a')], [url('b')]]);
		expect(orderOf(media.pause, url('a'))).toBeLessThan(orderOf(media.play, url('b')));
		expect(media.play).not.toHaveBeenCalledWith(url('old'));
		expect(audioOf(container)).not.toBeNull();
		expect(container.querySelectorAll('audio')).toHaveLength(1);
	});

	it('overlayShowsDriverCodeAndNameInTeamColour', () => {
		const {rerender} = render(<RadioPanel feed={[]} rows={ROWS}/>);
		fireEvent.click(screen.getByRole('button', {name: 'Radio on'}));
		rerender(<RadioPanel feed={[clip('a', 14, '2023-05-28T13:00:00Z')]} rows={ROWS}/>);

		const overlay = screen.queryByRole('status');
		expect(overlay).not.toBeNull();
		expect(within(overlay).getByText('TEAM RADIO')).toBeTruthy();
		const code = within(overlay).getByText('ALO');
		const name = within(overlay).getByText('Fernando Alonso');
		expect(code.style.color).toBe('rgb(53, 140, 117)');
		expect(name.style.color).toBe('rgb(53, 140, 117)');
	});

	it('progressBarFollowsTimeupdate', () => {
		const {container, rerender} = render(<RadioPanel feed={[]} rows={ROWS}/>);
		fireEvent.click(screen.getByRole('button', {name: 'Radio on'}));
		rerender(<RadioPanel feed={[clip('a', 1, '2023-05-28T13:00:00Z')]} rows={ROWS}/>);

		const audio = audioOf(container);
		Object.defineProperty(audio, 'duration', {configurable: true, value: 8});
		Object.defineProperty(audio, 'currentTime', {configurable: true, value: 2});
		act(() => fireEvent.timeUpdate(audio));

		const bar = screen.queryByRole('progressbar');
		expect(bar).not.toBeNull();
		expect(bar.getAttribute('aria-valuenow')).toBe('25');
		expect(bar.firstChild.style.width).toBe('25%');

		Object.defineProperty(audio, 'currentTime', {configurable: true, value: 6});
		act(() => fireEvent.timeUpdate(audio));

		expect(bar.firstChild.style.width).toBe('75%');
	});

	it('lateClipsAfterFinishedStillAppearInTheList', () => {
		const race = [clip('pre', 1, '2023-05-28T12:50:00Z'), flag('chequered', '2023-05-28T14:51:58Z', 'CHEQUERED FLAG')];
		const late = Array.from({length: 16}, (_, i) =>
			clip(`late-${i}`, 44, `2023-05-28T14:${String(52 + Math.floor(i / 4)).padStart(2, '0')}:${String((i % 4) * 10).padStart(2, '0')}Z`));

		render(<RadioPanel feed={[...race, ...late]} rows={ROWS}/>);

		const items = screen.getAllByRole('listitem');
		expect(items).toHaveLength(17);
		expect(screen.getAllByRole('button', {name: /^Play /})).toHaveLength(17);
		expect(screen.queryByText('CHEQUERED FLAG')).toBeNull();
	});

	it('clickingAClipDirectlyInterruptsTheQueue', () => {
		const before = [clip('old', 44, '2023-05-28T12:59:00Z')];
		const {container, rerender} = render(<RadioPanel feed={before} rows={ROWS}/>);
		fireEvent.click(screen.getByRole('button', {name: 'Radio on'}));
		const withA = [...before, clip('a', 1, '2023-05-28T13:00:00Z')];
		rerender(<RadioPanel feed={withA} rows={ROWS}/>);
		const withB = [...withA, clip('b', 14, '2023-05-28T13:01:00Z')];
		rerender(<RadioPanel feed={withB} rows={ROWS}/>);

		fireEvent.click(screen.getByRole('button', {name: 'Play HAM 12:59:00'}));

		expect(media.play.mock.calls).toEqual([[url('a')], [url('old')]]);
		expect(orderOf(media.pause, url('a'))).toBeLessThan(orderOf(media.play, url('old')));

		act(() => fireEvent.ended(audioOf(container)));

		expect(media.play.mock.calls).toEqual([[url('a')], [url('old')], [url('b')]]);
	});

	it('clickingAClipWithoutRadioOnPlaysOnlyThatClip', () => {
		const feed = [clip('a', 1, '2023-05-28T13:00:00Z')];
		const {container, rerender} = render(<RadioPanel feed={feed} rows={ROWS}/>);

		fireEvent.click(screen.getByRole('button', {name: 'Play VER 13:00:00'}));
		expect(media.play.mock.calls).toEqual([[url('a')]]);

		act(() => fireEvent.ended(audioOf(container)));
		rerender(<RadioPanel feed={[...feed, clip('b', 14, '2023-05-28T13:01:00Z')]} rows={ROWS}/>);

		expect(media.play.mock.calls).toEqual([[url('a')]]);
		expect(screen.queryByRole('status')).toBeNull();
	});

	it('radioOffStopsTheQueue', () => {
		const {container, rerender} = render(<RadioPanel feed={[]} rows={ROWS}/>);
		fireEvent.click(screen.getByRole('button', {name: 'Radio on'}));
		const withA = [clip('a', 1, '2023-05-28T13:00:00Z')];
		rerender(<RadioPanel feed={withA} rows={ROWS}/>);

		fireEvent.click(screen.getByRole('button', {name: 'Radio off'}));
		rerender(<RadioPanel feed={[...withA, clip('b', 14, '2023-05-28T13:01:00Z')]} rows={ROWS}/>);

		expect(media.pause).toHaveBeenCalledWith(url('a'));
		expect(media.play.mock.calls).toEqual([[url('a')]]);
		expect(screen.queryByRole('status')).toBeNull();
		expect(audioOf(container)).not.toBeNull();
	});
});
