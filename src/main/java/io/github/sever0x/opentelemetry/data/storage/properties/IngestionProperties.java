package io.github.sever0x.opentelemetry.data.storage.properties;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "ingestion")
public class IngestionProperties {

	private String bucket;

	private int windowDurationMinutes;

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
