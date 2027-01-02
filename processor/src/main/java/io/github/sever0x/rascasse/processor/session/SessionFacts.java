package io.github.sever0x.rascasse.processor.session;

import io.github.sever0x.rascasse.event.BestLap;
import io.github.sever0x.rascasse.event.BestSector;
import io.github.sever0x.rascasse.event.DriverSessionFacts;
import io.github.sever0x.rascasse.event.PartClock;
import io.github.sever0x.rascasse.event.Penalty;
import io.github.sever0x.rascasse.event.SessionPhase;
import io.github.sever0x.rascasse.event.SessionState;
import io.github.sever0x.rascasse.event.StandingsBefore;
import io.github.sever0x.rascasse.event.TrackFlag;
import io.github.sever0x.rascasse.event.Weather;
import io.github.sever0x.rascasse.processor.session.ParsedControl.Action;
import io.github.sever0x.rascasse.processor.state.Payloads;
import jakarta.annotation.Nullable;
import tools.jackson.databind.JsonNode;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.function.UnaryOperator;

/**
 * The session as the fold of race control, weather and the drivers' lap histories has it so far.
 * Every method returns a new value and changes nothing, so the fold can run inside a processing node
 * and its result can be stored whole. Applying the same race control record twice in a row gives the
 * same facts as applying it once.
 *
 * <p>The flag of the whole track is kept in parts, and {@link #toState} reads them in this order: a
 * red flag ({@code baseFlag = RED}) until the next green light; then a safety car
 * ({@code safetyCar}) until the track is clear; then the yellow sectors; then {@code baseFlag}, which
 * is {@code GREEN} or {@code CHEQUERED}. A clear track under a red flag leaves the red flag up: the
 * session resumes on the green light.
 *
 * <p>A qualifying part may run in more than one window when a red flag stops it, so {@code windows}
 * keeps every window of every part. A lap belongs to the part whose windows hold its start. Outside
 * qualifying there is one part, {@code 0}, and it is the whole session.
 *
 * <p>{@code race} is set by the first race control record that carries a lap number: race control
 * counts laps in a race only. It is what leaves {@code gapToFastest} empty in a race.
 *
 * <p>{@code standingsBefore} grows by one driver or one team per record of the standings before the
 * session. A driver or a team already held keeps the values it was first given: those are the
 * standings before the session, and nothing later in the run moves them.
 *
 * <p>{@code year} and {@code sessionName} choose the qualifying rules and stay out of the contract. They
 * come from the {@code sessions} record, which can arrive after a part has started, since no order holds
 * between topics. They are {@code null} until then, and in a value stored before these fields existed.
 */
public record SessionFacts(
		SessionPhase phase,
		@Nullable Integer qualifyingPart,
		@Nullable PartClock partClock,
		@Nullable Integer knockoutFrom,
		@Nullable Integer eliminatedFrom,
		TrackFlag baseFlag,
		@Nullable TrackFlag safetyCar,
		Map<Integer, TrackFlag> yellowSectors,
		@Nullable Boolean drsEnabled,
		@Nullable Weather weather,
		boolean race,
		Map<Integer, List<PartWindow>> windows,
		Map<Integer, DriverFacts> drivers,
		@Nullable StandingsBefore standingsBefore,
		@Nullable Integer year,
		@Nullable String sessionName
) {

	public SessionFacts {
		yellowSectors = Map.copyOf(yellowSectors);
		windows = Map.copyOf(windows);
		drivers = Map.copyOf(drivers);
	}

	public static SessionFacts initial() {
		return new SessionFacts(SessionPhase.NOT_STARTED, null, null, null, null, TrackFlag.GREEN, null,
				Map.of(), null, null, false, Map.of(), Map.of(), null, null, null);
	}

	/**
	 * These facts with one race control record applied. A deleted lap is not applied here: it belongs
	 * to the driver's {@link LapHistory}, and {@link #withHistory} brings the result back. A part started
	 * with no {@code rules} has no clock and no knock-out zone.
	 */
	public SessionFacts onControl(ParsedControl control, Instant at, @Nullable QualifyingRules rules) {
		Draft draft = new Draft(this);
		draft.race |= control.lapNumber() != null;
		switch (control.kind()) {
			case FLAG -> draft.flag(control);
			case SAFETY_CAR -> draft.safetyCar(control);
			case SESSION -> draft.session(control, at, rules);
			case DRS -> {
				if (control.action() != null) {
					draft.drsEnabled = control.action() == Action.ENABLED;
				}
			}
			case PENALTY -> {
				Integer driver = control.driver();
				Integer seconds = control.penaltySeconds();
				if (driver != null && seconds != null) {
					draft.driver(driver, facts -> facts.withPenalty(new Penalty(seconds, at, control.message())));
				}
			}
			case INVESTIGATION -> {
				if (control.action() != null) {
					control.driverNumbers().forEach(driver -> draft.driver(driver, facts -> facts.withInvestigation(control.action() == Action.OPENED)));
				}
			}
			case BLACK_AND_WHITE -> {
				Integer driver = control.driver();
				if (driver != null) {
					draft.driver(driver, DriverFacts::withBlackAndWhite);
				}
			}
			default -> {
				// Blue flags, deleted laps and text with no pattern change nothing the session holds.
			}
		}
		return draft.build();
	}

	/**
	 * The rules this session runs by, or {@code null} if the regulations have none for it. Until the
	 * {@code sessions} record arrives they are the default ones.
	 */
	@Nullable
	public QualifyingRules rules(QualifyingRegulations regulations) {
		return year == null || sessionName == null ? regulations.defaultRules() : regulations.rulesFor(year, sessionName);
	}

	/**
	 * These facts with the year and the name of the session. What the rules decided before is decided
	 * again by the new ones, so the facts are those a fold that knew the session from the start would
	 * have: the clock keeps the time the part has run, and a running clock keeps running.
	 */
	public SessionFacts onSession(int year, String sessionName, QualifyingRegulations regulations) {
		Draft draft = new Draft(this);
		draft.year = year;
		draft.sessionName = sessionName;
		draft.changeRules(rules(regulations), regulations.rulesFor(year, sessionName));
		return draft.build();
	}

	/** These facts with one weather record applied: the latest record replaces the one before. */
	public SessionFacts onWeather(JsonNode record) {
		Draft draft = new Draft(this);
		draft.weather = new Weather(Payloads.doubleField(record, "air_temperature"), Payloads.doubleField(record, "track_temperature"),
				Payloads.intField(record, "humidity"), Payloads.doubleField(record, "pressure"),
				Payloads.doubleField(record, "wind_speed"), Payloads.intField(record, "wind_direction"),
				SessionPayloads.flag(record, "rainfall"));
		return draft.build();
	}

	/**
	 * These facts with one record of the standings before the session - a driver for
	 * {@code championship_drivers_before}, a team for {@code championship_teams_before} - or
	 * {@code null} when the record lacks a field this build can read.
	 */
	@Nullable
	public SessionFacts onStandingBefore(String type, JsonNode record) {
		Integer position = Payloads.intField(record, "position_start");
		Double points = Payloads.doubleField(record, "points_start");
		if (position == null || points == null) {
			return null;
		}
		List<StandingsBefore.Driver> drivers = standingsBefore == null ? List.of() : standingsBefore.drivers();
		List<StandingsBefore.Team> teams = standingsBefore == null ? List.of() : standingsBefore.teams();
		if ("championship_drivers_before".equals(type)) {
			Integer driver = Payloads.intField(record, "driver_number");
			if (driver == null) {
				return null;
			}
			if (drivers.stream().noneMatch(held -> held.driverNumber() == driver)) {
				drivers = sorted(drivers, new StandingsBefore.Driver(driver, position, points),
						Comparator.comparingInt(StandingsBefore.Driver::position).thenComparingInt(StandingsBefore.Driver::driverNumber));
			}
		} else {
			String team = Payloads.stringField(record, "team_name");
			if (team == null) {
				return null;
			}
			if (teams.stream().noneMatch(held -> held.teamName().equals(team))) {
				teams = sorted(teams, new StandingsBefore.Team(team, position, points),
						Comparator.comparingInt(StandingsBefore.Team::position).thenComparing(StandingsBefore.Team::teamName));
			}
		}
		Draft draft = new Draft(this);
		draft.standingsBefore = new StandingsBefore(drivers, teams);
		return draft.build();
	}

	private static <T> List<T> sorted(List<T> held, T added, Comparator<T> order) {
		List<T> all = new ArrayList<>(held);
		all.add(added);
		all.sort(order);
		return all;
	}

	/** These facts with the bests of {@code driverNumber} taken from its history. */
	public SessionFacts withHistory(int driverNumber, LapHistory history) {
		Draft draft = new Draft(this);
		Map<Integer, PartBest> bests = history.bests();
		draft.driver(driverNumber, facts -> facts.withBests(bests));
		return draft.build();
	}

	/**
	 * The part a lap that started at {@code dateStart} belongs to: {@code 0} outside qualifying, the part
	 * whose windows hold it in qualifying, {@code null} if none does.
	 */
	@Nullable
	public Integer partOf(@Nullable Instant dateStart) {
		if (qualifyingPart == null) {
			return 0;
		}
		if (dateStart == null) {
			return null;
		}
		for (Map.Entry<Integer, List<PartWindow>> part : windows.entrySet()) {
			if (part.getValue().stream().anyMatch(window -> window.holds(dateStart))) {
				return part.getKey();
			}
		}
		return null;
	}

	/**
	 * The contract value for these facts. The session best, each driver's best and gap, and the track
	 * flag are read out of the facts here rather than stored, so a new qualifying part moves them all
	 * at once.
	 */
	public SessionState toState(long sessionKey, Instant runId, long version, Instant eventTime) {
		int current = qualifyingPart == null ? 0 : qualifyingPart;
		Leader fastest = fastest(current);
		List<BestSector> sessionBestSectors = sessionBestSectors(current);
		Map<Integer, DriverSessionFacts> facts = new TreeMap<>();
		drivers.forEach((driver, held) -> {
			DriverSessionFacts driverFacts = driverFacts(driver, held, current, fastest);
			if (driverFacts != null) {
				facts.put(driver, driverFacts);
			}
		});
		return new SessionState(sessionKey, runId, version, eventTime, phase, qualifyingPart, partClock, knockoutFrom,
				eliminatedFrom, trackFlag(), List.copyOf(new TreeMap<>(yellowSectors).keySet()), drsEnabled, weather,
				fastest == null ? null : bestLap(fastest.driver, fastest.mark), sessionBestSectors, facts, standingsBefore);
	}

	private TrackFlag trackFlag() {
		if (baseFlag == TrackFlag.RED) {
			return TrackFlag.RED;
		}
		if (safetyCar != null) {
			return safetyCar;
		}
		if (yellowSectors.containsValue(TrackFlag.DOUBLE_YELLOW)) {
			return TrackFlag.DOUBLE_YELLOW;
		}
		return yellowSectors.isEmpty() ? baseFlag : TrackFlag.YELLOW;
	}

	/** Who holds the fastest lap of the part, and that lap. */
	private record Leader(int driver, LapMark mark) {
	}

	@Nullable
	private Leader fastest(int part) {
		Leader fastest = null;
		for (Map.Entry<Integer, DriverFacts> driver : new TreeMap<>(drivers).entrySet()) {
			LapMark lap = driver.getValue().bests().getOrDefault(part, PartBest.NONE).lap();
			if (lap != null && lap.beats(fastest == null ? null : fastest.mark)) {
				fastest = new Leader(driver.getKey(), lap);
			}
		}
		return fastest;
	}

	private List<BestSector> sessionBestSectors(int part) {
		List<BestSector> sectors = new ArrayList<>(3);
		for (int sector = 1; sector <= 3; sector++) {
			Leader fastest = null;
			for (Map.Entry<Integer, DriverFacts> driver : new TreeMap<>(drivers).entrySet()) {
				LapMark mark = driver.getValue().bests().getOrDefault(part, PartBest.NONE).sector(sector);
				if (mark != null && mark.beats(fastest == null ? null : fastest.mark)) {
					fastest = new Leader(driver.getKey(), mark);
				}
			}
			if (fastest == null) {
				return List.of();
			}
			sectors.add(new BestSector(sector, fastest.driver, TimeText.sector(fastest.mark.millis())));
		}
		return sectors;
	}

	/** One driver's facts for the contract, or {@code null} when the session holds none about the driver. */
	@Nullable
	private DriverSessionFacts driverFacts(int driver, DriverFacts held, int current, @Nullable Leader fastest) {
		Map<Integer, BestLap> bestByPart = new TreeMap<>();
		if (qualifyingPart != null) {
			held.bests().forEach((part, best) -> {
				LapMark lap = best.lap();
				if (part >= 1 && lap != null) {
					bestByPart.put(part, bestLap(driver, lap));
				}
			});
		}
		PartBest shown = held.bests().getOrDefault(shownPart(held, current), PartBest.NONE);
		LapMark shownLap = shown.lap();
		BestLap best = shownLap == null ? null : bestLap(driver, shownLap);
		List<String> bestSectors = shown.sectors().stream().map(mark -> TimeText.sector(mark.millis())).toList();
		LapMark currentLap = held.bests().getOrDefault(current, PartBest.NONE).lap();
		String gapToFastest = race || fastest == null || currentLap == null || fastest.driver == driver
				? null : TimeText.gap(currentLap.millis() - fastest.mark.millis());
		if (best == null && bestByPart.isEmpty() && held.penalties().isEmpty() && !held.underInvestigation() && !held.blackAndWhite()) {
			return null;
		}
		return new DriverSessionFacts(best, bestByPart, bestSectors, gapToFastest, held.penalties(),
				held.underInvestigation(), held.blackAndWhite());
	}

	/**
	 * The part whose best a driver shows: the current one, or in qualifying the latest earlier part the
	 * driver set a time in, so a driver knocked out in Q1 keeps the Q1 time.
	 */
	private int shownPart(DriverFacts held, int current) {
		if (qualifyingPart == null) {
			return current;
		}
		for (int part = current; part >= 1; part--) {
			if (held.bests().getOrDefault(part, PartBest.NONE).lap() != null) {
				return part;
			}
		}
		return current;
	}

	private static BestLap bestLap(int driver, LapMark mark) {
		return new BestLap(driver, mark.lapNumber(), TimeText.lap(mark.millis()));
	}

	/** A mutable copy, so each apply step names the fields it changes and nothing else. */
	private static final class Draft {

		private SessionPhase phase;
		private Integer qualifyingPart;
		private PartClock partClock;
		private Integer knockoutFrom;
		private Integer eliminatedFrom;
		private TrackFlag baseFlag;
		private TrackFlag safetyCar;
		private final Map<Integer, TrackFlag> yellowSectors;
		private Boolean drsEnabled;
		private Weather weather;
		private boolean race;
		private final Map<Integer, List<PartWindow>> windows;
		private final Map<Integer, DriverFacts> drivers;
		private StandingsBefore standingsBefore;
		private Integer year;
		private String sessionName;

		private Draft(SessionFacts facts) {
			phase = facts.phase();
			qualifyingPart = facts.qualifyingPart();
			partClock = facts.partClock();
			knockoutFrom = facts.knockoutFrom();
			eliminatedFrom = facts.eliminatedFrom();
			baseFlag = facts.baseFlag();
			safetyCar = facts.safetyCar();
			yellowSectors = new HashMap<>(facts.yellowSectors());
			drsEnabled = facts.drsEnabled();
			weather = facts.weather();
			race = facts.race();
			windows = new HashMap<>(facts.windows());
			drivers = new HashMap<>(facts.drivers());
			standingsBefore = facts.standingsBefore();
			year = facts.year();
			sessionName = facts.sessionName();
		}

		private void flag(ParsedControl control) {
			String flag = control.flag();
			if (flag == null) {
				return;
			}
			if (control.sector() != null) {
				switch (flag) {
					case "YELLOW" -> yellowSectors.put(control.sector(), TrackFlag.YELLOW);
					case "DOUBLE YELLOW" -> yellowSectors.put(control.sector(), TrackFlag.DOUBLE_YELLOW);
					case "CLEAR" -> yellowSectors.remove(control.sector());
					default -> {
						// Another flag in one sector says nothing about the track.
					}
				}
				return;
			}
			switch (flag) {
				case "GREEN", "RED" -> {
					baseFlag = TrackFlag.valueOf(flag);
					safetyCar = null;
				}
				case "CHEQUERED" -> baseFlag = TrackFlag.CHEQUERED;
				case "CLEAR" -> safetyCar = null;
				default -> {
					// A flag this fold does not know leaves the track as it was.
				}
			}
		}

		private void safetyCar(ParsedControl control) {
			boolean virtual = "VSC".equals(control.flag());
			if (control.action() == Action.DEPLOYED) {
				safetyCar = virtual ? TrackFlag.VSC : TrackFlag.SC;
			} else if (control.action() == Action.ENDING && virtual) {
				safetyCar = TrackFlag.VSC_ENDING;
			}
		}

		private void session(ParsedControl control, Instant at, @Nullable QualifyingRules rules) {
			Action action = control.action();
			if (action == null) {
				return;
			}
			phase = switch (action) {
				case STARTED -> SessionPhase.STARTED;
				case ABORTED -> SessionPhase.ABORTED;
				case FINISHED -> SessionPhase.FINISHED;
				default -> phase;
			};
			Integer part = control.qualifyingPart();
			if (part == null) {
				return;
			}
			if (action == Action.STARTED) {
				startPart(part, at, rules);
			} else if (action == Action.ABORTED || action == Action.FINISHED) {
				stopPart(part, at);
				if (action == Action.FINISHED && knockoutFrom != null) {
					eliminatedFrom = knockoutFrom;
				}
			}
		}

		private void startPart(int part, Instant at, @Nullable QualifyingRules rules) {
			if (!Integer.valueOf(part).equals(qualifyingPart)) {
				qualifyingPart = part;
				Long duration = rules == null ? null : rules.durationSeconds(part);
				partClock = duration == null ? null : new PartClock(duration, duration, at);
				knockoutFrom = rules == null ? null : rules.knockoutFrom(part);
			} else if (partClock != null && partClock.runningSince() == null) {
				partClock = new PartClock(partClock.durationSeconds(), partClock.remainingSeconds(), at);
			}
			List<PartWindow> partWindows = windows.getOrDefault(part, List.of());
			if (partWindows.isEmpty() || partWindows.getLast().to() != null) {
				List<PartWindow> opened = new ArrayList<>(partWindows);
				opened.add(new PartWindow(at, null));
				windows.put(part, List.copyOf(opened));
			}
		}

		private void stopPart(int part, Instant at) {
			if (Integer.valueOf(part).equals(qualifyingPart) && partClock != null && partClock.runningSince() != null) {
				partClock = stopped(partClock, at);
			}
			List<PartWindow> partWindows = windows.getOrDefault(part, List.of());
			if (!partWindows.isEmpty() && partWindows.getLast().to() == null) {
				List<PartWindow> closed = new ArrayList<>(partWindows);
				closed.set(closed.size() - 1, new PartWindow(partWindows.getLast().from(), at));
				windows.put(part, List.copyOf(closed));
			}
		}

		private static PartClock stopped(PartClock running, Instant at) {
			double ran = Duration.between(running.runningSince(), at).toMillis() / 1000.0;
			return new PartClock(running.durationSeconds(), Math.max(0, running.remainingSeconds() - ran), null);
		}

		private void changeRules(@Nullable QualifyingRules before, @Nullable QualifyingRules after) {
			if (qualifyingPart == null || Objects.equals(before, after)) {
				return;
			}
			partClock = after == null ? null : clockOf(qualifyingPart, after);
			knockoutFrom = after == null ? null : after.knockoutFrom(qualifyingPart);
			// The place says which part set it: each part knocks out from a lower one than the part before.
			for (int part = qualifyingPart; part >= 1 && eliminatedFrom != null && before != null; part--) {
				if (eliminatedFrom.equals(before.knockoutFrom(part))) {
					eliminatedFrom = after == null ? null : after.knockoutFrom(part);
					break;
				}
			}
		}

		/** The clock of a part run again from its windows: each one runs it, the gap between two stops it. */
		@Nullable
		private PartClock clockOf(int part, QualifyingRules rules) {
			Long duration = rules.durationSeconds(part);
			if (duration == null) {
				return null;
			}
			PartClock clock = new PartClock(duration, duration, null);
			for (PartWindow window : windows.getOrDefault(part, List.of())) {
				clock = new PartClock(duration, clock.remainingSeconds(), window.from());
				if (window.to() != null) {
					clock = stopped(clock, window.to());
				}
			}
			return clock;
		}

		private void driver(int driver, UnaryOperator<DriverFacts> change) {
			drivers.put(driver, change.apply(drivers.getOrDefault(driver, DriverFacts.NONE)));
		}

		private SessionFacts build() {
			return new SessionFacts(phase, qualifyingPart, partClock, knockoutFrom, eliminatedFrom, baseFlag, safetyCar,
					yellowSectors, drsEnabled, weather, race, windows, drivers, standingsBefore, year, sessionName);
		}
	}
}
