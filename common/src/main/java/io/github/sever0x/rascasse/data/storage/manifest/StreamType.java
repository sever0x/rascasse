package io.github.sever0x.rascasse.data.storage.manifest;

import java.util.Arrays;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Single source of truth describing every OpenF1 stream the loader ingests: how it is keyed,
 * where its event time lives, whether it is chunked, and how replay should treat it.
 *
 * <p>Both the loader (ingestion order + manifest descriptors) and the future replay service
 * (Kafka keying + time-merge strategy) read this catalog instead of hard-coding endpoint names.
 *
 * <p>The {@link Role} captures the central finding about OpenF1 timestamps:
 * <ul>
 *   <li>{@link Role#TIMESERIES} - the record carries its own event time in {@link #timestampField};
 *       replay merges these straight by time.</li>
 *   <li>{@link Role#DERIVED_TIME} - no timestamp on the record, but it is reconstructable. Only
 *       {@code stints} so far: its moment is the start of the first lap on the new tyre.</li>
 *   <li>{@link Role#STATIC} - aggregate/roster data with no meaningful event time; replay emits it
 *       once, off the timeline, before or after it as the {@link Release} says.</li>
 * </ul>
 *
 * <p>The {@link Release} says where a stream belongs relative to the timeline. It is a separate
 * property, not a fourth role, because the loader writes the role into the manifest as text, and a new role would change the
 * manifest of every new ingest.
 *
 * <p>{@link #CHAMPIONSHIP_DRIVERS_BEFORE} and {@link #CHAMPIONSHIP_TEAMS_BEFORE} come from no endpoint. The loader's
 * derive step writes them from the archived standings and keeps only the places and points before the session, so
 * the standings go out before the timeline and do not give the outcome away.
 */
public enum StreamType {
	// id                  partitionKey     timestampField  chunked  role               release
	DRIVERS             ("drivers",              PartKey.SESSION, null,         false, Role.STATIC,       Release.BEFORE_TIMELINE),
	SESSIONS            ("sessions",             PartKey.SESSION, null,         false, Role.STATIC,       Release.BEFORE_TIMELINE),
	WEATHER             ("weather",              PartKey.SESSION, "date",       false, Role.TIMESERIES,   Release.TIMELINE),
	RACE_CONTROL        ("race_control",         PartKey.SESSION, "date",       false, Role.TIMESERIES,   Release.TIMELINE),
	POSITION            ("position",             PartKey.DRIVER,  "date",       false, Role.TIMESERIES,   Release.TIMELINE),
	INTERVALS           ("intervals",            PartKey.DRIVER,  "date",       false, Role.TIMESERIES,   Release.TIMELINE),
	LAPS                ("laps",                 PartKey.DRIVER,  "date_start", false, Role.TIMESERIES,   Release.TIMELINE),
	PIT                 ("pit",                  PartKey.DRIVER,  "date",       false, Role.TIMESERIES,   Release.TIMELINE),
	STINTS              ("stints",               PartKey.DRIVER,  null,         false, Role.DERIVED_TIME, Release.TIMELINE),
	STARTING_GRID       ("starting_grid",        PartKey.SESSION, null,         false, Role.STATIC,       Release.AFTER_TIMELINE),
	SESSION_RESULT      ("session_result",       PartKey.SESSION, null,         false, Role.STATIC,       Release.AFTER_TIMELINE),
	TEAM_RADIO          ("team_radio",           PartKey.DRIVER,  "date",       false, Role.TIMESERIES,   Release.TIMELINE),
	OVERTAKES           ("overtakes",            PartKey.SESSION, "date",       false, Role.TIMESERIES,   Release.TIMELINE),
	CHAMPIONSHIP_DRIVERS("championship_drivers", PartKey.SESSION, null,         false, Role.STATIC,       Release.AFTER_TIMELINE),
	CHAMPIONSHIP_TEAMS  ("championship_teams",   PartKey.SESSION, null,         false, Role.STATIC,       Release.AFTER_TIMELINE),
	CHAMPIONSHIP_DRIVERS_BEFORE("championship_drivers_before", PartKey.SESSION, null, false, Role.STATIC, Release.BEFORE_TIMELINE),
	CHAMPIONSHIP_TEAMS_BEFORE  ("championship_teams_before",   PartKey.SESSION, null, false, Role.STATIC, Release.BEFORE_TIMELINE),
	CAR_DATA            ("car_data",             PartKey.DRIVER,  "date",       true,  Role.TIMESERIES,   Release.TIMELINE),
	LOCATION            ("location",             PartKey.DRIVER,  "date",       true,  Role.TIMESERIES,   Release.TIMELINE);

	/** Which OpenF1 field a record is keyed by - becomes the Kafka partition key. */
	public enum PartKey {
		DRIVER("driver_number"),
		SESSION("session_key");

		private final String field;

		PartKey(String field) {
			this.field = field;
		}

		public String field() {
			return field;
		}
	}

	public enum Role {
		TIMESERIES,
		DERIVED_TIME,
		STATIC
	}

	/**
	 * Where a stream belongs relative to the timeline. {@link #AFTER_TIMELINE} marks the streams that
	 * give the outcome of the session away: the results, the grid and the standings.
	 */
	public enum Release {
		BEFORE_TIMELINE,
		TIMELINE,
		AFTER_TIMELINE
	}

	private static final Map<String, StreamType> BY_ID = Arrays.stream(values())
			.collect(Collectors.toUnmodifiableMap(StreamType::id, type -> type));

	private final String id;
	private final PartKey partitionKey;
	private final String timestampField;
	private final boolean chunked;
	private final Role role;
	private final Release release;

	StreamType(String id, PartKey partitionKey, String timestampField, boolean chunked, Role role, Release release) {
		this.id = id;
		this.partitionKey = partitionKey;
		this.timestampField = timestampField;
		this.chunked = chunked;
		this.role = role;
		this.release = release;
	}

	/** Stream identifier; also the file/dir name in the archive (e.g. {@code position}, {@code car_data}). */
	public String id() {
		return id;
	}

	/**
	 * Kafka topic carrying this stream. Producer and consumer both derive the name here, so the catalog
	 * stays the single source of names: a topic spelled out in a {@code @KafkaListener} string would
	 * drift from {@code KafkaTopicsConfig} without anything failing at build time.
	 */
	public String topic() {
		return id + ".raw";
	}

	public PartKey partitionKey() {
		return partitionKey;
	}

	/** OpenF1 field holding the event time, or {@code null} for {@link Role#STATIC}/{@link Role#DERIVED_TIME}. */
	public String timestampField() {
		return timestampField;
	}

	public boolean chunked() {
		return chunked;
	}

	public Role role() {
		return role;
	}

	public Release release() {
		return release;
	}

	/**
	 * Looks a stream up by its {@link #id()} - the form it travels in inside {@code RawEvent.type()},
	 * where the enum itself was not carried so the envelope stays plain JSON.
	 *
	 * @throws IllegalArgumentException if no stream carries that id
	 */
	public static StreamType byId(String id) {
		StreamType type = BY_ID.get(id);
		if (type == null) {
			throw new IllegalArgumentException("Unknown stream id: " + id);
		}
		return type;
	}
}
