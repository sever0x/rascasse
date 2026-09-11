import {describe, it, expect} from 'vitest';
import {render, screen} from '@testing-library/react';
import LeaderboardTable from './LeaderboardTable.jsx';

function row(overrides = {}) {
	return {
		driverNumber: 1,
		code: 'VER',
		fullName: 'Max Verstappen',
		teamName: 'Red Bull Racing',
		teamColour: '3671C6',
		position: 1,
		positionDelta: 0,
		gapToLeader: null,
		lapNumber: 1,
		lastLap: null,
		tyre: 'SOFT',
		tyreAge: 1,
		...overrides
	};
}

describe('LeaderboardTable', () => {
	it('leaderGapIsADash', () => {
		render(<LeaderboardTable rows={[row({position: 1, gapToLeader: null})]} sessionType="Race"/>);
		const dataRow = screen.getByText('VER').closest('tr');
		expect(dataRow.textContent).toContain('—');
	});

	it('gapIsADashInAPracticeSessionFromTheFirstRender', () => {
		render(<LeaderboardTable rows={[row({position: null, gapToLeader: null})]} sessionType="Practice"/>);
		const dataRow = screen.getByText('VER').closest('tr');
		expect(dataRow.textContent).toContain('—');
	});

	it('nullGapInARaceIsAnEmptyCell', () => {
		render(<LeaderboardTable rows={[row({position: 2, gapToLeader: null})]} sessionType="Race"/>);
		const dataRow = screen.getByText('VER').closest('tr');
		const gapCell = dataRow.querySelectorAll('td')[5];
		expect(gapCell.textContent).toBe('');
	});

	it('nullLastLapIsAnEmptyCell', () => {
		render(<LeaderboardTable rows={[row({lastLap: null})]} sessionType="Race"/>);
		const dataRow = screen.getByText('VER').closest('tr');
		const lastLapCell = dataRow.querySelectorAll('td')[7];
		expect(lastLapCell.textContent).toBe('');
	});

	it('neverRendersNullOrUndefinedText', () => {
		const allNull = row({
			code: null,
			fullName: null,
			teamName: null,
			teamColour: null,
			position: null,
			positionDelta: null,
			gapToLeader: null,
			lapNumber: null,
			lastLap: null,
			tyre: null,
			tyreAge: null
		});
		const {container} = render(<LeaderboardTable rows={[allNull]} sessionType="Race"/>);
		expect(container.textContent).not.toMatch(/null/i);
		expect(container.textContent).not.toMatch(/undefined/i);
	});

	it('positionDeltaIsSigned', () => {
		const {container} = render(
			<LeaderboardTable
				rows={[
					row({driverNumber: 1, code: 'AAA', positionDelta: 4}),
					row({driverNumber: 2, code: 'BBB', positionDelta: -2}),
					row({driverNumber: 3, code: 'CCC', positionDelta: 0})
				]}
				sessionType="Race"
			/>
		);
		expect(container.textContent).toContain('+4');
		expect(container.textContent).toContain('-2');
		expect(container.textContent).toContain('0');
	});
});
