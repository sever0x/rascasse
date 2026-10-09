import {useEffect, useEffectEvent, useRef, useState} from 'react';
import {BLOCK_TITLES, DEFAULT_LAYOUT, LAYOUT_BLOCKS} from './blocks.js';
import {clearLayout, readLayout, writeLayout} from './layoutStorage.js';
import {cssLength, dropTargetAt, geometry, moveBlock, resizeAt, sameLayout, tileRects, GAP_PX} from './layoutModel.js';
import {useLayoutMode} from './useLayoutMode.js';
import {BlockShownContext} from './blockVisibility.js';
import BlockBoundary from './BlockBoundary.jsx';

// The pointer moves this far before a press on a title bar becomes a drag, so a click stays a click.
const DRAG_THRESHOLD_PX = 4;

// One press of an arrow key on a focused splitter moves it this far; with Shift, four times as far.
const KEY_STEP_PX = 24;

const splitterKey = splitter => (splitter.kind === 'columns' ? `c${splitter.index}` : `b${splitter.column}-${splitter.index}`);

function placeStyle(item) {
	return {left: cssLength(item.x), top: cssLength(item.y), width: cssLength(item.w), height: cssLength(item.h)};
}

/** Where to draw the mark of a drop target, in pixels inside the dashboard. */
function markOf(layout, target, width, height) {
	if (target === null || target.kind === 'swap') {
		return null;
	}
	if (target.kind === 'column') {
		const left = target.index === 0 ? 0 : width - GAP_PX;
		return {className: 'drop-mark drop-mark-column', style: {left, top: 0, width: GAP_PX, height}};
	}
	const rects = Object.values(tileRects(layout, width, height)).filter(rect => rect.column === target.column);
	const below = rects.find(rect => rect.index === target.index);
	const above = rects.find(rect => rect.index === target.index - 1);
	const top = below ? below.top - GAP_PX : above.top + above.height;
	const {left, width: columnWidth} = below ?? above;
	return {className: 'drop-mark drop-mark-row', style: {left, top, width: columnWidth, height: GAP_PX}};
}

/**
 * The dashboard: every block in its own panel, arranged for the screen it is on.
 *
 * On a wide screen the panels tile the space in columns. The viewer drags a panel by its title bar:
 * dropped on the middle of another panel the two swap places, near its top or bottom edge it goes
 * above or below it, at the far left or right it opens a new column. The gaps between panels are
 * splitters that resize the two neighbours, by pointer or by arrow keys. Every move keeps the tiling
 * whole (see `layoutModel.js`), and the layout is saved in this browser; "Reset layout" forgets it.
 * A narrower screen stacks the panels in a fixed order, a phone shows one at a time under tabs.
 *
 * The panels are rendered flat, in the same order, in every arrangement, and placed by style alone.
 * A panel that moves to another column therefore stays the same element: the radio keeps playing,
 * a filter keeps its choice. A panel on a phone tab the viewer is not on stays mounted too; it learns
 * it is out of sight from `BlockShownContext`. Each panel renders inside its own error boundary.
 *
 * `blocks` maps a block id to its content.
 */
export default function DashboardLayout({blocks}) {
	const mode = useLayoutMode();
	const [layout, setLayout] = useState(readLayout);
	const [tab, setTab] = useState(LAYOUT_BLOCKS[0]);
	const [drag, setDrag] = useState(null);
	const [resizing, setResizing] = useState(false);
	const tilesRef = useRef(null);
	const gesture = useRef(null);
	const tiling = mode === 'tiling';
	const {tiles, splitters} = geometry(layout);

	const commit = next => {
		setLayout(next);
		writeLayout(next);
	};

	const reset = () => {
		clearLayout();
		setLayout(DEFAULT_LAYOUT);
	};

	const box = () => {
		const rect = tilesRef.current?.getBoundingClientRect();
		return rect ?? {left: 0, top: 0, width: 0, height: 0};
	};

	const finish = () => {
		gesture.current = null;
		setDrag(null);
		setResizing(false);
	};

	// A splitter shows its layout while it moves; a gesture that does not end puts the old one back.
	const cancel = () => {
		if (gesture.current?.type === 'split') {
			setLayout(gesture.current.base);
		}
		finish();
	};

	const onEscape = useEffectEvent(event => {
		if (event.key === 'Escape') {
			cancel();
		}
	});

	const dragging = drag !== null;
	useEffect(() => {
		if (!dragging) {
			return undefined;
		}
		const onKey = event => onEscape(event);
		window.addEventListener('keydown', onKey);
		return () => window.removeEventListener('keydown', onKey);
	}, [dragging]);

	const own = event => gesture.current !== null && gesture.current.pointerId === event.pointerId;

	const dragTarget = (current, event) => {
		const rect = box();
		return {
			target: dropTargetAt(current.base, current.id, event.clientX - rect.left, event.clientY - rect.top, rect.width, rect.height),
			width: rect.width,
			height: rect.height
		};
	};

	const onHeadDown = (id, event) => {
		if (!tiling || event.button !== 0) {
			return;
		}
		event.preventDefault();
		event.currentTarget.setPointerCapture?.(event.pointerId);
		gesture.current = {type: 'drag', id, pointerId: event.pointerId, x: event.clientX, y: event.clientY, active: false, base: layout};
	};

	const onHeadMove = event => {
		const current = gesture.current;
		if (!own(event) || current.type !== 'drag') {
			return;
		}
		if (!current.active && Math.hypot(event.clientX - current.x, event.clientY - current.y) < DRAG_THRESHOLD_PX) {
			return;
		}
		current.active = true;
		setDrag({id: current.id, x: event.clientX, y: event.clientY, ...dragTarget(current, event)});
	};

	const onHeadUp = event => {
		const current = gesture.current;
		if (!own(event) || current.type !== 'drag') {
			return;
		}
		if (current.active) {
			const next = moveBlock(current.base, current.id, dragTarget(current, event).target);
			if (!sameLayout(next, current.base)) {
				commit(next);
			}
		}
		finish();
	};

	const onSplitDown = (splitter, event) => {
		if (event.button !== 0) {
			return;
		}
		event.preventDefault();
		event.currentTarget.setPointerCapture?.(event.pointerId);
		gesture.current = {type: 'split', splitter, pointerId: event.pointerId, x: event.clientX, y: event.clientY, base: layout, box: box()};
		setResizing(true);
	};

	const splitTo = (current, event) => {
		const delta = current.splitter.kind === 'columns' ? event.clientX - current.x : event.clientY - current.y;
		return resizeAt(current.base, current.splitter, delta, current.box.width, current.box.height);
	};

	const onSplitMove = event => {
		const current = gesture.current;
		if (own(event) && current.type === 'split') {
			setLayout(splitTo(current, event));
		}
	};

	const onSplitUp = event => {
		const current = gesture.current;
		if (own(event) && current.type === 'split') {
			commit(splitTo(current, event));
			finish();
		}
	};

	const onSplitKey = (splitter, event) => {
		const keys = splitter.kind === 'columns' ? {ArrowLeft: -1, ArrowRight: 1} : {ArrowUp: -1, ArrowDown: 1};
		const direction = keys[event.key];
		if (direction === undefined) {
			return;
		}
		event.preventDefault();
		const rect = box();
		const step = (event.shiftKey ? 4 : 1) * KEY_STEP_PX * direction;
		const next = resizeAt(layout, splitter, step, rect.width, rect.height);
		if (!sameLayout(next, layout)) {
			commit(next);
		}
	};

	const handlers = id => (tiling ? {
		onPointerDown: event => onHeadDown(id, event),
		onPointerMove: onHeadMove,
		onPointerUp: onHeadUp,
		onPointerCancel: cancel,
		title: 'Drag to move the panel'
	} : {});

	const mark = drag === null ? null : markOf(layout, drag.target, drag.width, drag.height);
	const classes = ['tiles', `mode-${mode}`, resizing && 'is-resizing', drag !== null && 'is-dragging'].filter(Boolean).join(' ');

	return (
		<div className="dashboard">
			{tiling && (
				<div className="dashboard-toolbar">
					<span className="dashboard-hint">Drag a title bar to move a panel · drag a gap to resize</span>
					<button type="button" className="btn btn-ghost btn-small" onClick={reset}>Reset layout</button>
				</div>
			)}
			{mode === 'tabs' && (
				<div className="tabbar" role="tablist" aria-label="Panels">
					{LAYOUT_BLOCKS.map(id => (
						<button
							key={id}
							type="button"
							role="tab"
							id={`tab-${id}`}
							aria-selected={tab === id}
							aria-controls={`panel-${id}`}
							className="tab"
							onClick={() => setTab(id)}
						>
							{BLOCK_TITLES[id]}
						</button>
					))}
				</div>
			)}
			<div className={classes} ref={tilesRef}>
				{LAYOUT_BLOCKS.map(id => {
					const tile = tiles[id];
					const tileClasses = [
						'tile',
						`tile-${id}`,
						drag?.id === id && 'is-lifted',
						drag?.target?.kind === 'swap' && drag.target.id === id && 'is-swap-target',
						mode === 'tabs' && tab !== id && 'is-hidden'
					].filter(Boolean).join(' ');
					return (
						<div
							key={id}
							id={`panel-${id}`}
							className={tileClasses}
							data-tile={id}
							data-column={tile.column}
							data-index={tile.index}
							style={tiling ? placeStyle(tile) : undefined}
							role={mode === 'tabs' ? 'tabpanel' : undefined}
							aria-labelledby={mode === 'tabs' ? `tab-${id}` : undefined}
						>
							<div className={tiling ? 'tile-head is-handle' : 'tile-head'} {...handlers(id)}>
								{tiling && <span className="tile-grip" aria-hidden="true"/>}
								<h2 className="tile-title">{BLOCK_TITLES[id]}</h2>
							</div>
							<div className="tile-body">
								<BlockShownContext value={mode !== 'tabs' || tab === id}>
									<BlockBoundary title={BLOCK_TITLES[id]}>{blocks[id] ?? null}</BlockBoundary>
								</BlockShownContext>
							</div>
						</div>
					);
				})}
				{tiling && splitters.map(splitter => (
					<div
						key={splitterKey(splitter)}
						className={`splitter splitter-${splitter.kind}`}
						style={placeStyle(splitter)}
						role="separator"
						tabIndex={0}
						aria-orientation={splitter.kind === 'columns' ? 'vertical' : 'horizontal'}
						aria-label={splitter.kind === 'columns' ? 'Resize columns' : 'Resize panels'}
						onPointerDown={event => onSplitDown(splitter, event)}
						onPointerMove={onSplitMove}
						onPointerUp={onSplitUp}
						onPointerCancel={cancel}
						onKeyDown={event => onSplitKey(splitter, event)}
					/>
				))}
				{mark && <div className={mark.className} style={mark.style}/>}
			</div>
			{drag !== null && (
				<div className="drag-ghost" style={{transform: `translate(${drag.x + 14}px, ${drag.y + 14}px)`}} aria-hidden="true">
					{BLOCK_TITLES[drag.id]}
				</div>
			)}
		</div>
	);
}
