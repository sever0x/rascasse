import {useEffect, useRef, useState} from 'react';

const NO_COLOUR = '888888';

/** Clock time of the clip in UTC, the zone of every OpenF1 date. */
function clockOf(eventTime) {
	return new Date(eventTime).toISOString().slice(11, 19);
}

function driverOf(clip, drivers) {
	return drivers.get(clip.driverNumbers[0]) ?? null;
}

function colourOf(driver) {
	return `#${driver?.teamColour ?? NO_COLOUR}`;
}

function added(set, id) {
	return new Set(set).add(id);
}

/**
 * The team radio: every clip of the feed, newest first, and one `<audio>` element that plays them.
 *
 * Nothing plays on its own until the viewer presses "Radio on": a browser plays sound only after a
 * gesture on the page. From then on, every clip that arrives later joins a queue and plays when the
 * one before it ends; the clips already in the list at the press stay silent. A click on a clip
 * plays it at once and drops the clip it cut off; the queue goes on with the next clip after it.
 *
 * The clip on air is derived, not stored: the clicked clip if there is one, otherwise the oldest
 * queued clip not yet played. An effect only points the element at that clip. It pauses the element
 * before it calls `play()` on the next clip, so two clips never sound at once.
 *
 * The page plays the OpenF1 mp3 straight from its own host. That host sends no CORS header, which
 * `<audio>` does not need.
 */
export default function RadioPanel({feed, rows}) {
	const audioRef = useRef(null);
	// ids of the clips in the list when "Radio on" was pressed; `null` while the radio is off
	const [heardBefore, setHeardBefore] = useState(null);
	// ids of the clips played to the end, cut off or picked by hand - none of them is queued again
	const [done, setDone] = useState(() => new Set());
	const [picked, setPicked] = useState(null);
	const [progress, setProgress] = useState(null);

	const clips = feed.filter(event => event.kind === 'TEAM_RADIO' && event.recordingUrl);
	const drivers = new Map(rows.map(row => [row.driverNumber, row]));
	const queued = heardBefore === null
		? []
		: clips.filter(clip => !heardBefore.has(clip.id) && !done.has(clip.id));
	const onAir = picked ?? queued[0] ?? null;
	const onAirId = onAir?.id ?? null;
	const onAirUrl = onAir?.recordingUrl ?? null;

	const finish = id => {
		setDone(ids => added(ids, id));
		setPicked(clip => (clip?.id === id ? null : clip));
	};

	useEffect(() => {
		const audio = audioRef.current;
		audio.pause();
		if (onAirUrl === null) {
			return;
		}
		audio.src = onAirUrl;
		// A clip the browser refuses or cannot fetch is skipped, or the queue would stall behind it.
		// AbortError only says the clip was cut off by the next one.
		audio.play()?.catch(error => {
			if (error?.name !== 'AbortError') {
				setDone(ids => added(ids, onAirId));
				setPicked(clip => (clip?.id === onAirId ? null : clip));
			}
		});
	}, [onAirId, onAirUrl]);

	const toggleRadio = () => {
		setHeardBefore(heardBefore === null ? new Set(clips.map(clip => clip.id)) : null);
	};

	const play = clip => {
		if (onAir !== null && onAir.id !== clip.id) {
			setDone(ids => added(ids, onAir.id));
		}
		setDone(ids => added(ids, clip.id));
		setPicked(clip);
	};

	const trackProgress = event => {
		const {currentTime, duration} = event.currentTarget;
		if (onAirId !== null && duration > 0) {
			setProgress({id: onAirId, percent: Math.round(currentTime / duration * 100)});
		}
	};

	const onAirDriver = onAir === null ? null : driverOf(onAir, drivers);
	const percent = progress?.id === onAirId ? progress.percent : 0;

	return (
		<section className="radio">
			<div className="radio-bar">
				<button
					type="button"
					className={heardBefore === null ? 'btn btn-small radio-toggle' : 'btn btn-small radio-toggle is-on'}
					aria-pressed={heardBefore !== null}
					onClick={toggleRadio}
				>
					<span className="btn-icon icon-speaker" aria-hidden="true"/>
					{heardBefore === null ? 'Radio on' : 'Radio off'}
				</button>
				<span className="radio-hint">{heardBefore === null ? 'Off · new clips stay silent' : 'On · new clips play in turn'}</span>
			</div>
			{onAir !== null && (
				<div className="radio-overlay" role="status" style={{'--team': colourOf(onAirDriver)}}>
					<span className="radio-label">TEAM RADIO</span>
					<span className="radio-wave" aria-hidden="true"><i/><i/><i/><i/></span>
					<strong style={{color: colourOf(onAirDriver)}}>{onAirDriver?.code ?? onAir.driverNumbers[0]}</strong>
					{' '}
					<span className="radio-name" style={{color: colourOf(onAirDriver)}}>{onAirDriver?.fullName ?? ''}</span>
					<div className="radio-progress" role="progressbar" aria-valuemin={0} aria-valuemax={100} aria-valuenow={percent}>
						<div className="radio-progress-fill" style={{width: `${percent}%`, background: colourOf(onAirDriver)}}/>
					</div>
				</div>
			)}
			<ul className="radio-clips">
				{clips.toReversed().map(clip => {
					const driver = driverOf(clip, drivers);
					const code = driver?.code ?? clip.driverNumbers[0];
					const time = clockOf(clip.eventTime);
					return (
						<li key={clip.id} className={clip.id === onAirId ? 'radio-clip on-air' : 'radio-clip'} style={{'--team': colourOf(driver)}}>
							<button type="button" className="radio-play" aria-label={`Play ${code} ${time}`} onClick={() => play(clip)}>
								<span className="icon-play" aria-hidden="true"/>
							</button>
							<strong style={{color: colourOf(driver)}}>{code}</strong>
							<span className="radio-clip-name">{driver?.fullName ?? ''}</span>
							<time dateTime={clip.eventTime}>{time}</time>
						</li>
					);
				})}
			</ul>
			{clips.length === 0 && <p className="empty-note">No team radio yet</p>}
			<audio ref={audioRef} preload="none" onEnded={() => onAirId !== null && finish(onAirId)}
				onError={() => onAirId !== null && finish(onAirId)} onTimeUpdate={trackProgress}/>
		</section>
	);
}
