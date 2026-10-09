// A made-up circuit: it marks the place of the map and draws no real track.
const SKETCH = 'M60 150 L60 70 Q60 40 90 40 L200 40 Q225 40 235 60 L255 100 Q262 115 280 115 L320 115 Q345 115 345 140 '
	+ 'L345 160 Q345 185 320 185 L150 185 Q130 185 120 170 L110 155 Q100 140 80 145 Z';

/**
 * The place of the track map on the dashboard. The map itself is not built yet: the panel names the
 * circuit of the selected session and says the map is not there, so the layout already has its
 * size and position.
 */
export default function TrackMapPanel({summary}) {
	return (
		<div className="track-map">
			<svg className="track-map-sketch" viewBox="0 0 400 225" role="img" aria-label="Track map placeholder">
				<path d={SKETCH} className="track-map-line"/>
				<path d="M60 112 L60 92" className="track-map-start"/>
			</svg>
			<div className="track-map-caption">
				{summary?.circuit && <span className="track-map-circuit">{summary.circuit}</span>}
				<span className="track-map-note">Track map not available yet</span>
			</div>
		</div>
	);
}
