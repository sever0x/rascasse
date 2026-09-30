package io.github.sever0x.opentelemetry.processor.properties;

import io.github.sever0x.opentelemetry.processor.session.QualifyingRules;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Positive;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

@Validated
@ConfigurationProperties(prefix = "processor")
public class ProcessorProperties {

	// memory keeps the twenty-or-so keys of one session on the JVM heap and restores them from the
	// changelog on every restart; rocksdb persists the store under spring.kafka.streams.state-dir.
	@Pattern(regexp = "memory|rocksdb", message = "processor.store-type must be 'memory' or 'rocksdb'")
	private String storeType = "memory";

	@Valid
	private Qualifying qualifying = new Qualifying();

	public String getStoreType() {
		return storeType;
	}

	public void setStoreType(String storeType) {
		this.storeType = storeType;
	}

	public Qualifying getQualifying() {
		return qualifying;
	}

	public void setQualifying(Qualifying qualifying) {
		this.qualifying = qualifying;
	}

	/**
	 * The regulation qualifying runs by. The defaults are the 2023 rules; another season needs other
	 * values here, not other code.
	 */
	public static class Qualifying {

		@NotEmpty
		private List<Duration> partDurations = new ArrayList<>(QualifyingRules.REGULATION_2023.partDurations());

		@NotEmpty
		private List<Integer> knockouts = new ArrayList<>(QualifyingRules.REGULATION_2023.knockouts());

		@Positive
		private int cars = QualifyingRules.REGULATION_2023.cars();

		public List<Duration> getPartDurations() {
			return partDurations;
		}

		public void setPartDurations(List<Duration> partDurations) {
			this.partDurations = partDurations;
		}

		public List<Integer> getKnockouts() {
			return knockouts;
		}

		public void setKnockouts(List<Integer> knockouts) {
			this.knockouts = knockouts;
		}

		public int getCars() {
			return cars;
		}

		public void setCars(int cars) {
			this.cars = cars;
		}

		public QualifyingRules toRules() {
			return new QualifyingRules(partDurations, knockouts, cars);
		}
	}
}
