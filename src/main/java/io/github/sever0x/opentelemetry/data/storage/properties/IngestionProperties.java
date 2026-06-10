package io.github.sever0x.opentelemetry.data.storage.properties;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "ingestion")
public class IngestionProperties {

	private String bucket;

	private long partSizeBytes;

	private int windowDurationMinutes;

	public String getBucket() {
		return bucket;
	}

	public void setBucket(String bucket) {
		this.bucket = bucket;
	}

	public long getPartSizeBytes() {
		return partSizeBytes;
	}

	public void setPartSizeBytes(long partSizeBytes) {
		this.partSizeBytes = partSizeBytes;
	}

	public int getWindowDurationMinutes() {
		return windowDurationMinutes;
	}

	public void setWindowDurationMinutes(int windowDurationMinutes) {
		this.windowDurationMinutes = windowDurationMinutes;
	}
}
