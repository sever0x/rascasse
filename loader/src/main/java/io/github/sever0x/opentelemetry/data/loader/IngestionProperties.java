package io.github.sever0x.opentelemetry.data.loader;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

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

	/**
	 * When set, only the meeting (Grand Prix weekend) with this key is ingested instead of the
	 * whole year. Null/absent means ingest every meeting. See {@code /meetings} for valid keys.
	 */
	private Long meetingKey;

	public String getBucket() {
		return bucket;
	}

	public void setBucket(String bucket) {
		this.bucket = bucket;
	}

	public Long getMeetingKey() {
		return meetingKey;
	}

	public void setMeetingKey(Long meetingKey) {
		this.meetingKey = meetingKey;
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
