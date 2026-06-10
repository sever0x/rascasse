package io.github.sever0x.opentelemetry.data.storage.properties;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "ingestion")
public class IngestionProperties {

	private String bucket;

	private int windowDurationMinutes;

	private int partDurationMinutes;

	public String getBucket() {
		return bucket;
	}

	public void setBucket(String bucket) {
		this.bucket = bucket;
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
