package io.github.sever0x.rascasse.processor;

import io.github.sever0x.rascasse.processor.properties.ProcessorProperties;
import io.github.sever0x.rascasse.processor.session.QualifyingRegulations;
import io.github.sever0x.rascasse.processor.session.QualifyingRegulations.Regulation;
import io.github.sever0x.rascasse.processor.session.QualifyingRules;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.BindException;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.ConfigurationPropertySources;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.core.env.PropertySource;
import org.springframework.core.io.ClassPathResource;

import java.io.IOException;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The qualifying rules come from configuration, by year and session: the processor reads no archive to learn them. */
class QualifyingPropertiesTest {

	private static final String FIRST = "processor.qualifying.regulations[0].";

	private static final String SECOND = "processor.qualifying.regulations[1].";

	@Test
	void picksTheLatestRegulationNotAfterTheYear() {
		QualifyingRegulations regulations = new ProcessorProperties().getQualifying().toRegulations();

		QualifyingRules of2023 = rules(18, 15, 12, 5, 20);
		QualifyingRules of2026 = rules(18, 15, 13, 6, 22);
		assertThat(regulations.rulesFor(2023, "Qualifying")).isEqualTo(of2023);
		assertThat(regulations.rulesFor(2024, "Qualifying")).isEqualTo(of2023);
		assertThat(regulations.rulesFor(2025, "Sprint Qualifying")).isEqualTo(rules(12, 10, 8, 5, 20));
		assertThat(regulations.rulesFor(2026, "Qualifying")).isEqualTo(of2026);
		assertThat(regulations.rulesFor(2027, "Sprint Qualifying")).isEqualTo(rules(12, 10, 8, 6, 22));
		assertThat(regulations.rulesFor(2022, "Qualifying")).as("before the first entry").isNull();
		assertThat(regulations.rulesFor(2026, "Race")).isNull();
		assertThat(regulations.defaultRules()).isEqualTo(of2026);
	}

	/** The session names carry a space, which a key without brackets loses. */
	@Test
	void applicationYamlHoldsTheSameRegulationsAsTheDefaults() throws IOException {
		List<PropertySource<?>> yaml = new YamlPropertySourceLoader().load("application", new ClassPathResource("application.yaml"));

		// Bound on its own, not through ProcessorProperties: the defaults there would hide a key the file misspells.
		List<Regulation> bound = new Binder(ConfigurationPropertySources.from(yaml))
				.bind("processor.qualifying.regulations", Bindable.listOf(Regulation.class)).get();

		assertThat(bound).isEqualTo(new ProcessorProperties().getQualifying().getRegulations());
	}

	@Test
	void rejectsNonIncreasingYears() {
		Map<String, String> values = regulation(FIRST, "2026", "18m,15m,12m", "5,5", "20");
		values.putAll(regulation(SECOND, "2026", "18m,15m,13m", "6,6", "22"));

		assertRejected(values, "2026 follows 2026");
	}

	@Test
	void rejectsARegulationWithoutAYear() {
		Map<String, String> values = regulation(FIRST, "2023", "18m,15m,12m", "5,5", "20");
		values.remove(FIRST + "from-year");

		assertRejected(values, "needs a from-year");
	}

	@Test
	void rejectsKnockoutsOfWrongLength() {
		assertRejected(regulation(FIRST, "2023", "18m,15m,12m", "5,5,5", "20"), "3 part(s)");
	}

	@Test
	void rejectsKnockingOutEveryCar() {
		assertRejected(regulation(FIRST, "2023", "18m,15m,12m", "10,10", "20"), "leave cars of 20");
	}

	@Test
	void rejectsALatestRegulationWithoutQualifying() {
		assertRejected(new HashMap<>(Map.of(FIRST + "from-year", "2023")), "no rules for 'Qualifying'");
	}

	private static void assertRejected(Map<String, String> values, String reason) {
		Binder binder = new Binder(new MapConfigurationPropertySource(values));
		assertThatThrownBy(() -> binder.bind("processor", ProcessorProperties.class))
				.isInstanceOf(BindException.class)
				.rootCause().hasMessageContaining(reason);
	}

	private static Map<String, String> regulation(String prefix, String year, String durations, String knockouts, String cars) {
		return new HashMap<>(Map.of(
				prefix + "from-year", year,
				prefix + "sessions.[Qualifying].part-durations", durations,
				prefix + "sessions.[Qualifying].knockouts", knockouts,
				prefix + "sessions.[Qualifying].cars", cars));
	}

	private static QualifyingRules rules(int first, int second, int third, int knockout, int cars) {
		return new QualifyingRules(List.of(Duration.ofMinutes(first), Duration.ofMinutes(second), Duration.ofMinutes(third)),
				List.of(knockout, knockout), cars);
	}
}
