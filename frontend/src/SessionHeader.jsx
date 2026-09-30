import {useEffect, useState} from 'react';

// How often the header reads the broadcast clock. Four reads a second keep a countdown of whole
// seconds from skipping a second at 1x.
const CLOCK_READ_MS = 250;

/** Label and colours of each track flag, as the broadcast paints them. */
const TRACK_FLAG_STYLE = {
	GREEN: {label: 'GREEN', style: {background: '#1f9d55', color: '#ffffff'}},
	YELLOW: {label: 'YELLOW', style: {background: '#f5c518', color: '#12121a'}},
	DOUBLE_YELLOW: {
		label: 'DOUBLE YELLOW',
		style: {background: 'repeating-linear-gradient(90deg, #f5c518 0 45%, #12121a 45% 55%)', color: '#12121a'}
	},
	SC: {label: 'SAFETY CAR', style: {background: '#f5c518', color: '#12121a'}},
	VSC: {label: 'VIRTUAL SAFETY CAR', style: {background: '#f5c518', color: '#12121a'}},
	VSC_ENDING: {label: 'VSC ENDING', style: {background: '#f5c518', color: '#12121a', opacity: 0.7}},
	RED: {label: 'RED FLAG', style: {background: '#d62d20', color: '#ffffff'}},
	CHEQUERED: {
		label: 'CHEQUERED FLAG',
		style: {background: 'repeating-conic-gradient(#ffffff 0 25%, #12121a 0 50%) 0 0 / 12px 12px', color: '#d62d20'}
	}
};

function isNumber(value) {
	return typeof value === 'number' && Number.isFinite(value);
}

/** `m:ss`, or `h:mm:ss` from an hour up. Rounds up, so a countdown shows its full length at the
 *  start and reaches `0:00` at the end. */
function formatCountdown(seconds) {
	const whole = Math.ceil(Math.max(0, seconds));
	const hours = Math.floor(whole / 3600);
	const minutes = Math.floor(whole / 60) % 60;
	const secs = String(whole % 60).padStart(2, '0');
	return hours > 0 ? `${hours}:${String(minutes).padStart(2, '0')}:${secs}` : `${minutes}:${secs}`;
}

/** Seconds left in the qualifying part: the processor's `remainingSeconds` at `runningSince`, less
 *  the air time since. A stopped part (`runningSince == null`) holds its value. Air time behind
 *  `runningSince` subtracts nothing, so a clock that lags the state never adds time. */
function qualifyingSecondsLeft(partClock, now) {
	if (!isNumber(partClock?.remainingSeconds)) {
		return null;
	}
	const since = Date.parse(partClock.runningSince);
	if (partClock.runningSince == null || now == null || Number.isNaN(since)) {
		return partClock.remainingSeconds;
	}
	return partClock.remainingSeconds - Math.max(0, now - since) / 1000;
}

/** Seconds from the air time to the scheduled end of a practice session. A red flag does not stop
 *  practice, so nothing but the end date counts. */
function practiceSecondsLeft(dateEnd, now) {
	const end = Date.parse(dateEnd);
	if (now == null || Number.isNaN(end)) {
		return null;
	}
	return (end - now) / 1000;
}

function countdownOf(session, summary, now) {
	if (summary?.sessionType === 'Qualifying' && session?.partClock != null) {
		const part = isNumber(session.qualifyingPart) ? `Q${session.qualifyingPart}` : null;
		return {part, seconds: qualifyingSecondsLeft(session.partClock, now)};
	}
	if (summary?.sessionType === 'Practice') {
		return {part: null, seconds: practiceSecondsLeft(summary.dateEnd, now)};
	}
	return null;
}

function sessionTitle(summary) {
	if (summary == null) {
		return '';
	}
	return [summary.year, summary.country, summary.sessionName].filter(part => part != null).join(' ');
}

function TrackFlag({flag}) {
	if (flag == null) {
		return null;
	}
	const known = TRACK_FLAG_STYLE[flag];
	return (
		<span className={`track-flag flag-${String(flag).toLowerCase().replace('_', '-')}`} style={known?.style}>
			{known?.label ?? String(flag)}
		</span>
	);
}

function WeatherStrip({weather}) {
	if (weather == null) {
		return null;
	}
	const items = [
		isNumber(weather.trackTemperature) ? `Track ${weather.trackTemperature} °C` : null,
		isNumber(weather.airTemperature) ? `Air ${weather.airTemperature} °C` : null,
		isNumber(weather.windSpeed) ? `Wind ${weather.windSpeed} m/s` : null
	].filter(item => item != null);
	return (
		<span className="weather">
			{items.join(' · ')}
			{weather.rainfall === true && <span className="rain" role="img" aria-label="Rain"> ☂ Rain</span>}
		</span>
	);
}

/**
 * The strip above the timing tower: session name, track flag, yellow sectors, the countdown of the
 * qualifying part or the practice session, and the weather.
 *
 * The countdown runs on air time, not on wall time. `clock` is the function `useBroadcastClock`
 * returns; the header reads it on its own timer. Qualifying counts down the part clock that the
 * processor folds from race control, and that clock stops on a red flag. Practice counts down to
 * `summary.dateEnd`, and a red flag does not stop it. A race has no countdown.
 *
 * While `status` is `reconnecting`, the broadcast clock falls back to the last `playhead`, which is
 * behind the time on air by up to one status interval times the speed. The header shows the air time
 * it last read while connected instead, so the countdown stops rather than jumping back. When the
 * stream is back, the countdown moves on from the broadcast clock again.
 */
export default function SessionHeader({session, summary, clock, status}) {
	const [held, setHeld] = useState(null);

	useEffect(() => {
		if (status === 'reconnecting') {
			return undefined;
		}
		const id = setInterval(() => setHeld(clock()), CLOCK_READ_MS);
		return () => clearInterval(id);
	}, [clock, status]);

	const now = status === 'reconnecting' && held != null ? held : clock();
	const countdown = countdownOf(session, summary, now);
	const yellowSectors = Array.isArray(session?.yellowSectors) ? session.yellowSectors : [];

	return (
		<header className="session-header">
			<span className="session-title">{sessionTitle(summary)}</span>
			<TrackFlag flag={session?.trackFlag}/>
			{yellowSectors.length > 0 && (
				<span className="yellow-sectors">Yellow in sector {yellowSectors.join(', ')}</span>
			)}
			{countdown?.part != null && <span className="session-part">{countdown.part}</span>}
			{countdown != null && isNumber(countdown.seconds) && (
				<span className="session-clock">{formatCountdown(countdown.seconds)}</span>
			)}
			<WeatherStrip weather={session?.weather}/>
		</header>
	);
}
