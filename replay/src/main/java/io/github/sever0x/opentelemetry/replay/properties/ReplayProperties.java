package io.github.sever0x.opentelemetry.replay.properties;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;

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

	// No default on purpose: a silent one would read the archive from the wrong bucket, and the
	// broadcast would fail on a missing manifest instead of on a missing property.
	@NotBlank
	private String bucket;

	// A typo here would leave no EventSink bean at all (both are @ConditionalOnProperty) and fail
	// startup with an unrelated NoSuchBeanDefinitionException; reject it by name instead.
	@Pattern(regexp = "kafka|console", message = "replay.sink must be 'kafka' or 'console'")
	private String sink = "kafka";

	/**
	 * Whether the configured session starts broadcasting on boot. Off by default, because the normal
	 * trigger is the REST call and booting into a broadcast would make every start - a test loading
	 * the context included - open the archive and produce into Kafka for real. Turn it on to run the
	 * stream plane on its own.
	 */
	private boolean autorun = false;

	/**
	 * Whether {@code car_data} and {@code location} go on air. Off by default: they are about a million
	 * records a race, and nothing downstream reads them yet. Off, the two streams stay out of the merge,
	 * so their files are not even opened. Separate from {@code sink}, because it decides what is sent,
	 * not where.
	 */
	private boolean telemetry = false;

	/**
	 * How long Kafka keeps the records of the chunked streams ({@code car_data}, {@code location}).
	 * A broadcast with telemetry puts about 290 MB of them into the two topics, and the broker default
	 * keeps a week of every run. Applied to topics that already exist as well, through
	 * {@code spring.kafka.admin.modify-topic-configs}.
	 */
	@NotNull
	private Duration telemetryRetention = Duration.ofHours(6);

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

	public boolean isTelemetry() {
		return telemetry;
	}

	public void setTelemetry(boolean telemetry) {
		this.telemetry = telemetry;
	}

	public String getSink() {
		return sink;
	}

	public void setSink(String sink) {
		this.sink = sink;
	}

	public Duration getTelemetryRetention() {
		return telemetryRetention;
	}

	public void setTelemetryRetention(Duration telemetryRetention) {
		this.telemetryRetention = telemetryRetention;
	}
}
