package io.github.sever0x.rascasse.data.loader;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import org.hibernate.validator.constraints.time.DurationMin;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;
import java.util.List;
import java.util.Map;

@Validated
@ConfigurationProperties(prefix = "ingestion")
public class IngestionProperties {

	// No default on purpose: a silent one would write the archive into the wrong bucket.
	@NotBlank
	private String bucket;

	/** Span of one OpenF1 request window. Zero would make the loader ask for an empty range forever. */
	@Min(1)
	private int windowDurationMinutes;

	/** Span of one part file, and the resume granularity. Zero would give a part per window. */
	@Min(1)
	private int partDurationMinutes;

	// No default on purpose: a silent one would download hours of the wrong season.
	@NotNull
	private Integer year;

	/**
	 * The meetings (Grand Prix weekends) of the year to ingest. Empty means every meeting. A key the year
	 * does not have stops the run. See {@code /meetings?year=} for valid keys.
	 */
	@NotNull
	private List<Long> meetingKeys = List.of();

	/**
	 * The sessions of a meeting to ingest, by {@code session_name}. The testing days ({@code Day 1} to
	 * {@code Day 3}) are left out by default. A meeting is locked once every session named here is in the
	 * archive, so a longer list later does not reach a meeting that a shorter one has locked.
	 */
	@NotEmpty
	private List<String> sessionNames = List.of("Practice 1", "Practice 2", "Practice 3", "Sprint Qualifying",
			"Sprint", "Qualifying", "Race");

	/**
	 * How long after its end a session is left alone. OpenF1 fills in results and penalties after the
	 * finish, and a session once archived as complete is never fetched again.
	 */
	@NotNull
	@DurationMin
	private Duration settleTime = Duration.ofHours(6);

	/**
	 * Which session of the same meeting set the grid of a session, by {@code session_name}. OpenF1 keeps
	 * the grid under the key of that qualifying and has none under the key of the race.
	 */
	@NotNull
	private Map<String, String> gridSource = Map.of("Race", "Qualifying", "Sprint", "Sprint Qualifying");

	public String getBucket() {
		return bucket;
	}

	public void setBucket(String bucket) {
		this.bucket = bucket;
	}

	public Integer getYear() {
		return year;
	}

	public void setYear(Integer year) {
		this.year = year;
	}

	public List<Long> getMeetingKeys() {
		return meetingKeys;
	}

	public void setMeetingKeys(List<Long> meetingKeys) {
		this.meetingKeys = meetingKeys;
	}

	public List<String> getSessionNames() {
		return sessionNames;
	}

	public void setSessionNames(List<String> sessionNames) {
		this.sessionNames = sessionNames;
	}

	public Duration getSettleTime() {
		return settleTime;
	}

	public void setSettleTime(Duration settleTime) {
		this.settleTime = settleTime;
	}

	public Map<String, String> getGridSource() {
		return gridSource;
	}

	public void setGridSource(Map<String, String> gridSource) {
		this.gridSource = gridSource;
	}

	public int getWindowDurationMinutes() {
		return windowDurationMinutes;
	}

	public void setWindowDurationMinutes(int windowDurationMinutes) {
		this.windowDurationMinutes = windowDurationMinutes;
	}

	public int getPartDurationMinutes() {
		return partDurationMinutes;
	}

	public void setPartDurationMinutes(int partDurationMinutes) {
		this.partDurationMinutes = partDurationMinutes;
	}
}
