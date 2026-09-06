package io.github.sever0x.opentelemetry.replay.properties;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties(prefix = "replay")
public class ReplayProperties {

	/**
	 * Session to broadcast on boot; only read when {@code autorun} is on. Deliberately not constrained
	 * here: a service started with {@code replay.autorun=false} - a REST-triggered replayer, or a test
	 * merely loading the context - has no session to name yet, and a startup-time constraint would make
	 * it configure a dummy one. {@code ManifestReader.readForSession} rejects an unset key at the point
	 * of use, where the caller that actually needs it is in scope.
	 */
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
	 * Whether the configured session starts broadcasting on boot. Off by default since phase 3: the
	 * broadcast is triggered over REST by a viewer opening a cold session, and booting into one would
	 * make every start - a test loading the context included - open the archive and produce into Kafka
	 * for real. Turn it on to run the stream plane without serving.
	 */
	private boolean autorun = false;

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
