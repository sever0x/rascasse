package io.github.sever0x.opentelemetry.data.storage.manifest;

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
 *       {@code stints} so far: its moment is {@code laps[lap_number == lap_start].date_start}.</li>
 *   <li>{@link Role#STATIC} - aggregate/roster data with no meaningful event time; replay emits it
 *       once as a snapshot at broadcast start rather than on the timeline.</li>
 * </ul>
 */
public enum StreamType {
	// id                  partitionKey     timestampField  chunked  role
	DRIVERS             ("drivers",              PartKey.SESSION, null,         false, Role.STATIC),
	WEATHER             ("weather",              PartKey.SESSION, "date",       false, Role.TIMESERIES),
	RACE_CONTROL        ("race_control",         PartKey.SESSION, "date",       false, Role.TIMESERIES),
	POSITION            ("position",             PartKey.DRIVER,  "date",       false, Role.TIMESERIES),
	INTERVALS           ("intervals",            PartKey.DRIVER,  "date",       false, Role.TIMESERIES),
	LAPS                ("laps",                 PartKey.DRIVER,  "date_start", false, Role.TIMESERIES),
	PIT                 ("pit",                  PartKey.DRIVER,  "date",       false, Role.TIMESERIES),
	STINTS              ("stints",               PartKey.DRIVER,  null,         false, Role.DERIVED_TIME),
	STARTING_GRID       ("starting_grid",        PartKey.SESSION, null,         false, Role.STATIC),
	SESSION_RESULT      ("session_result",       PartKey.SESSION, null,         false, Role.STATIC),
	TEAM_RADIO          ("team_radio",           PartKey.DRIVER,  "date",       false, Role.TIMESERIES),
	OVERTAKES           ("overtakes",            PartKey.SESSION, "date",       false, Role.TIMESERIES),
	CHAMPIONSHIP_DRIVERS("championship_drivers", PartKey.SESSION, null,         false, Role.STATIC),
	CHAMPIONSHIP_TEAMS  ("championship_teams",   PartKey.SESSION, null,         false, Role.STATIC),
	CAR_DATA            ("car_data",             PartKey.DRIVER,  "date",       true,  Role.TIMESERIES),
	LOCATION            ("location",             PartKey.DRIVER,  "date",       true,  Role.TIMESERIES);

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

	private static final Map<String, StreamType> BY_ID = Arrays.stream(values())
			.collect(Collectors.toUnmodifiableMap(StreamType::id, type -> type));

	private final String id;
	private final PartKey partitionKey;
	private final String timestampField;
	private final boolean chunked;
	private final Role role;

	StreamType(String id, PartKey partitionKey, String timestampField, boolean chunked, Role role) {
		this.id = id;
		this.partitionKey = partitionKey;
		this.timestampField = timestampField;
		this.chunked = chunked;
		this.role = role;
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
