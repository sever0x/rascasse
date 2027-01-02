package io.github.sever0x.rascasse.processor.properties;

import io.github.sever0x.rascasse.processor.session.QualifyingRegulations;
import io.github.sever0x.rascasse.processor.session.QualifyingRegulations.Regulation;
import io.github.sever0x.rascasse.processor.session.QualifyingRules;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.Pattern;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;
import java.util.List;
import java.util.Map;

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
	 * The regulations qualifying runs by, one entry for each season that changed them. Another season
	 * needs another entry here, not other code. An entry given in the configuration replaces the whole
	 * list below.
	 */
	public static class Qualifying {

		@NotEmpty
		private List<Regulation> regulations = List.of(
				new Regulation(2023, Map.of(
						"Qualifying", rules(18, 15, 12, 5, 20),
						"Sprint Qualifying", rules(12, 10, 8, 5, 20))),
				new Regulation(2026, Map.of(
						"Qualifying", rules(18, 15, 13, 6, 22),
						"Sprint Qualifying", rules(12, 10, 8, 6, 22))));

		public List<Regulation> getRegulations() {
			return regulations;
		}

		public void setRegulations(List<Regulation> regulations) {
			this.regulations = new QualifyingRegulations(regulations).regulations();
		}

		public QualifyingRegulations toRegulations() {
			return new QualifyingRegulations(regulations);
		}

		private static QualifyingRules rules(int first, int second, int third, int knockout, int cars) {
			return new QualifyingRules(List.of(Duration.ofMinutes(first), Duration.ofMinutes(second), Duration.ofMinutes(third)),
					List.of(knockout, knockout), cars);
		}
	}
}
