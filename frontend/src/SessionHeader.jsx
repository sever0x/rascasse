import {useEffect, useState} from 'react';

// How often the header reads the broadcast clock. Four reads a second keep a countdown of whole
// seconds from skipping a second at 1x.
const CLOCK_READ_MS = 250;

/** The label of each track flag. Its colours are in the stylesheet, under `flag-<state>`. */
const TRACK_FLAG_LABEL = {
	GREEN: 'GREEN',
	YELLOW: 'YELLOW',
	DOUBLE_YELLOW: 'DOUBLE YELLOW',
	SC: 'SAFETY CAR',
	VSC: 'VIRTUAL SAFETY CAR',
	VSC_ENDING: 'VSC ENDING',
	RED: 'RED FLAG',
	CHEQUERED: 'CHEQUERED FLAG'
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

function SessionTitle({summary}) {
	if (summary == null) {
		return <span className="session-title session-title-empty">No session selected</span>;
	}
	return (
		<span className="session-title">
			{summary.country != null && <span className="session-country">{summary.country}</span>}
			{summary.sessionName != null && <span className="session-name">{summary.sessionName}</span>}
			{(summary.circuit != null || summary.year != null) && (
				<span className="session-meta">{[summary.circuit, summary.year].filter(part => part != null).join(' · ')}</span>
			)}
		</span>
	);
}

function TrackFlag({flag}) {
	if (flag == null) {
		return null;
	}
	return (
		<span className={`track-flag flag-${String(flag).toLowerCase().replace('_', '-')}`}>
			<span className="track-flag-swatch" aria-hidden="true"/>
			{TRACK_FLAG_LABEL[flag] ?? String(flag)}
		</span>
	);
}

function WeatherItem({label, value, unit}) {
	if (!isNumber(value)) {
		return null;
	}
	return (
		<span className="weather-item">
			<span className="weather-label">{label}</span>{' '}{`${value} ${unit}`}
		</span>
	);
}

function WeatherStrip({weather}) {
	if (weather == null) {
		return null;
	}
	return (
		<span className="weather">
			<WeatherItem label="Track" value={weather.trackTemperature} unit="°C"/>
			<WeatherItem label="Air" value={weather.airTemperature} unit="°C"/>
			<WeatherItem label="Wind" value={weather.windSpeed} unit="m/s"/>
			{weather.rainfall === true && <span className="rain" role="img" aria-label="Rain">Rain</span>}
		</span>
	);
}

/**
 * The strip under the top bar: session name, track flag, yellow sectors, the countdown of the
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
			<SessionTitle summary={summary}/>
			<span className="session-status">
				<TrackFlag flag={session?.trackFlag}/>
				{yellowSectors.length > 0 && (
					<span className="yellow-sectors">Yellow in sector {yellowSectors.join(', ')}</span>
				)}
			</span>
			{countdown != null && (countdown.part != null || isNumber(countdown.seconds)) && (
				<span className="session-timer">
					{countdown.part != null && <span className="session-part">{countdown.part}</span>}
					{isNumber(countdown.seconds) && <span className="session-clock">{formatCountdown(countdown.seconds)}</span>}
				</span>
			)}
			<WeatherStrip weather={session?.weather}/>
		</header>
	);
}
