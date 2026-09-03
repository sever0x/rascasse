package io.github.sever0x.opentelemetry.replay.properties;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties(prefix = "replay")
public class ReplayProperties {

	@Min(value = 1, message = "replay.session-key must name a session from the archive index")
	private long sessionKey;

	@Min(1)
	private int speed = 1;

	@NotBlank
	private String bucket;

	// A typo here would leave no EventSink bean at all (both are @ConditionalOnProperty) and fail
	// startup with an unrelated NoSuchBeanDefinitionException; reject it by name instead.
	@Pattern(regexp = "kafka|console", message = "replay.sink must be 'kafka' or 'console'")
	private String sink = "kafka";

	/**
	 * Whether the configured session starts broadcasting on boot. Off in tests, where merely loading
	 * the context would otherwise kick off a real replay in the background.
	 */
	private boolean autorun = true;

	public long getSessionKey() {
		return sessionKey;
	}

	public void setSessionKey(long sessionKey) {
		this.sessionKey = sessionKey;
	}

	public int getSpeed() {
		return speed;
	}

	public void setSpeed(int speed) {
		this.speed = speed;
	}

	public String getBucket() {
		return bucket;
	}

	public void setBucket(String bucket) {
		this.bucket = bucket;
	}

	public boolean isAutorun() {
		return autorun;
	}

	public void setAutorun(boolean autorun) {
		this.autorun = autorun;
	}

	public String getSink() {
		return sink;
	}

	public void setSink(String sink) {
		this.sink = sink;
	}
}
