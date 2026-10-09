import {useState} from 'react';
import {GridLayout, useContainerWidth} from 'react-grid-layout';
import 'react-grid-layout/css/styles.css';
import {GRID_COLUMNS, DEFAULT_LAYOUT} from './blocks.js';
import {clearLayout, placesOf, readLayout, samePlaces, writeLayout} from './layoutStorage.js';

// Grid units are this many pixels high; the default layout's heights are counted in them.
const ROW_HEIGHT = 30;

/**
 * The dashboard grid: every block of the layout in its own box, which the viewer drags and resizes.
 * The layout is saved in this browser and read back on the next visit; "Reset layout" forgets it.
 *
 * `blocks` maps a block id to its content. The grid matches a layout item to a child by the child's
 * `key`, so the component renders the boxes itself rather than taking children: `Children.map`
 * would prefix every key and no item would find its box.
 *
 * The grid measures no width of its own - `useContainerWidth` measures the wrapper and hands it in.
 * The grid also answers every new `layout` prop with `onLayoutChange`, including the default one a
 * reset sets. A layout with the same places as the one held is therefore not written, or the reset
 * would put the key straight back.
 */
export default function DashboardLayout({blocks}) {
	const {width, containerRef} = useContainerWidth();
	const [layout, setLayout] = useState(readLayout);

	const changeLayout = next => {
		if (samePlaces(next, layout)) {
			return;
		}
		writeLayout(next);
		setLayout(placesOf(next));
	};

	const reset = () => {
		clearLayout();
		setLayout(DEFAULT_LAYOUT);
	};

	return (
		<div className="dashboard" ref={containerRef}>
			<div className="dashboard-controls">
				<button type="button" onClick={reset}>Reset layout</button>
			</div>
			<GridLayout
				width={width}
				layout={layout}
				gridConfig={{cols: GRID_COLUMNS, rowHeight: ROW_HEIGHT}}
				onLayoutChange={changeLayout}
			>
				{layout.map(item => (
					<div key={item.i} className="dashboard-block">
						{blocks[item.i] ?? null}
					</div>
				))}
			</GridLayout>
		</div>
	);
}
