package io.github.sever0x.opentelemetry.processor.session;

import io.github.sever0x.opentelemetry.event.FeedKind;
import io.github.sever0x.opentelemetry.processor.session.ParsedControl.Action;
import io.github.sever0x.opentelemetry.processor.state.Payloads;
import jakarta.annotation.Nullable;
import tools.jackson.databind.JsonNode;

import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Reads one race control record: its category, flag and scope first, then its text.
 *
 * <p>Race control says most things only in text. A penalty, an investigation and a deleted lap are
 * category {@code Other}, and the driver is named as {@code CAR 27 (HUL)} with {@code driver_number}
 * left null. A deleted lap is found again by its time, never by the lap number in the text, which
 * does not match the lap in {@code laps}.
 *
 * <p>The parser never throws. It runs inside a Kafka Streams processing node, where an exception
 * kills the stream thread; text it cannot read is {@link FeedKind#OTHER}.
 */
public final class RaceControlParser {

	private static final Pattern CARS = Pattern.compile("CARS? (\\d+) \\(\\w+\\)(?: AND (\\d+) \\(\\w+\\))?");
	private static final Pattern TIME_PENALTY = Pattern.compile("(\\d+) SECOND TIME PENALTY FOR CAR (\\d+)");
	private static final Pattern SERVED_PENALTY = Pattern.compile("(?:DRIVE THROUGH|STOP AND GO)[^-]*? FOR CAR (\\d+)");
	private static final Pattern TIMED_DELETION = Pattern.compile("CAR (\\d+) \\(\\w+\\) TIME (\\d+):(\\d+)\\.(\\d{3}) DELETED");
	private static final Pattern DELETION = Pattern.compile("CAR (\\d+) \\(\\w+\\) LAP DELETED");

	private RaceControlParser() {
	}

	/** What {@code record} says; a missing record, like text with no pattern, is {@link FeedKind#OTHER}. */
	public static ParsedControl parse(@Nullable JsonNode record) {
		if (record == null) {
			return ParsedControl.other(List.of(), null, "");
		}
		String message = text(record, "message");
		try {
			return read(record, message);
		} catch (RuntimeException e) {
			return ParsedControl.other(List.of(), null, message);
		}
	}

	private static ParsedControl read(JsonNode record, String message) {
		List<Integer> drivers = drivers(record, message);
		Integer lapNumber = Payloads.intField(record, "lap_number");
		return switch (text(record, "category")) {
			case "Flag" -> flag(record, drivers, lapNumber, message);
			case "SessionStatus" -> new ParsedControl(FeedKind.SESSION, null, null, drivers, lapNumber,
					Payloads.intField(record, "qualifying_phase"), sessionAction(message), null, null, message);
			case "SafetyCar" -> new ParsedControl(FeedKind.SAFETY_CAR, message.contains("VIRTUAL") ? "VSC" : "SC", null,
					drivers, lapNumber, null, safetyCarAction(message), null, null, message);
			case "Drs" -> new ParsedControl(FeedKind.DRS, null, null, drivers, lapNumber, null, drsAction(message),
					null, null, message);
			default -> fromText(drivers, lapNumber, message);
		};
	}

	private static ParsedControl flag(JsonNode record, List<Integer> drivers, @Nullable Integer lapNumber, String message) {
		String flag = Payloads.stringField(record, "flag");
		FeedKind kind;
		if ("BLUE".equals(flag)) {
			kind = FeedKind.BLUE_FLAG;
		} else if ("BLACK AND WHITE".equals(flag)) {
			kind = FeedKind.BLACK_AND_WHITE;
		} else {
			kind = FeedKind.FLAG;
		}
		Integer sector = "Sector".equals(Payloads.stringField(record, "scope")) ? Payloads.intField(record, "sector") : null;
		return new ParsedControl(kind, flag, sector, drivers, lapNumber, null, null, null, null, message);
	}

	/** Penalties, deleted laps and investigations: category {@code Other}, told only in text. */
	private static ParsedControl fromText(List<Integer> drivers, @Nullable Integer lapNumber, String message) {
		Matcher timePenalty = TIME_PENALTY.matcher(message);
		if (timePenalty.find()) {
			return penalty(number(timePenalty.group(2)), number(timePenalty.group(1)), lapNumber, message);
		}
		Matcher servedPenalty = SERVED_PENALTY.matcher(message);
		if (servedPenalty.find()) {
			return penalty(number(servedPenalty.group(1)), 0, lapNumber, message);
		}
		Matcher timedDeletion = TIMED_DELETION.matcher(message);
		if (timedDeletion.find()) {
			return deletion(number(timedDeletion.group(1)), lapMillis(timedDeletion), lapNumber, message);
		}
		Matcher deletion = DELETION.matcher(message);
		if (deletion.find()) {
			return deletion(number(deletion.group(1)), null, lapNumber, message);
		}
		if (message.contains("NO FURTHER")) {
			return investigation(drivers, Action.CLOSED, lapNumber, message);
		}
		if (message.contains("UNDER INVESTIGATION") || message.contains("NOTED") || message.contains("WILL BE INVESTIGATED")) {
			return investigation(drivers, Action.OPENED, lapNumber, message);
		}
		return ParsedControl.other(drivers, lapNumber, message);
	}

	private static ParsedControl penalty(@Nullable Integer driver, @Nullable Integer seconds, @Nullable Integer lapNumber, String message) {
		return new ParsedControl(FeedKind.PENALTY, null, null, listOf(driver), lapNumber, null, null, seconds, null, message);
	}

	private static ParsedControl deletion(@Nullable Integer driver, @Nullable Long millis, @Nullable Integer lapNumber, String message) {
		return new ParsedControl(FeedKind.LAP_DELETED, null, null, listOf(driver), lapNumber, null, null, null, millis, message);
	}

	private static ParsedControl investigation(List<Integer> drivers, Action action, @Nullable Integer lapNumber, String message) {
		return new ParsedControl(FeedKind.INVESTIGATION, null, null, drivers, lapNumber, null, action, null, null, message);
	}

	@Nullable
	private static Action sessionAction(String message) {
		if (message.contains("STARTED")) {
			return Action.STARTED;
		}
		if (message.contains("ABORTED")) {
			return Action.ABORTED;
		}
		return message.contains("FINISHED") ? Action.FINISHED : null;
	}

	@Nullable
	private static Action safetyCarAction(String message) {
		if (message.contains("DEPLOYED")) {
			return Action.DEPLOYED;
		}
		if (message.contains("IN THIS LAP")) {
			return Action.IN_THIS_LAP;
		}
		return message.contains("ENDING") ? Action.ENDING : null;
	}

	@Nullable
	private static Action drsAction(String message) {
		if (message.contains("DISABLED")) {
			return Action.DISABLED;
		}
		return message.contains("ENABLED") ? Action.ENABLED : null;
	}

	/** {@code driver_number} when race control filled it, else every car the text names, in order. */
	private static List<Integer> drivers(JsonNode record, String message) {
		Integer field = Payloads.intField(record, "driver_number");
		if (field != null) {
			return List.of(field);
		}
		List<Integer> drivers = new ArrayList<>();
		Matcher cars = CARS.matcher(message);
		while (cars.find()) {
			add(drivers, number(cars.group(1)));
			add(drivers, number(cars.group(2)));
		}
		return drivers;
	}

	private static void add(List<Integer> drivers, @Nullable Integer driver) {
		if (driver != null && !drivers.contains(driver)) {
			drivers.add(driver);
		}
	}

	private static List<Integer> listOf(@Nullable Integer driver) {
		return driver == null ? List.of() : List.of(driver);
	}

	@Nullable
	private static Long lapMillis(Matcher deletion) {
		Integer minutes = number(deletion.group(2));
		Integer seconds = number(deletion.group(3));
		Integer millis = number(deletion.group(4));
		if (minutes == null || seconds == null || millis == null) {
			return null;
		}
		return minutes * 60_000L + seconds * 1000L + millis;
	}

	@Nullable
	private static Integer number(@Nullable String digits) {
		if (digits == null) {
			return null;
		}
		try {
			return Integer.valueOf(digits);
		} catch (NumberFormatException e) {
			return null;
		}
	}

	private static String text(JsonNode record, String field) {
		String value = Payloads.stringField(record, field);
		return value == null ? "" : value;
	}
}
