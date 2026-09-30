package io.github.sever0x.opentelemetry.processor;

import io.github.sever0x.opentelemetry.processor.topology.LapReveal;
import io.github.sever0x.opentelemetry.processor.topology.LapReveal.HeldLap;
import io.github.sever0x.opentelemetry.processor.topology.LapReveal.Revealed;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A {@code laps} record carries the time, the sectors, the mini-sectors and the speed traps of the lap
 * it opens, so all of them wait for the next lap and come out together. No Kafka here: the rule is a
 * plain function of the held lap and the lap now opening.
 */
class LapRevealTest {

	private static final JsonMapper MAPPER = JsonMapper.builder().build();

	private static final HeldLap LAP_TWELVE = new HeldLap(12, 84.594, 20.1, 40.2, 24.294,
			List.of(2049, 2051), List.of(2048), List.of(2064), 200, 180, 290);

	@Test
	void revealsAllFourGroupsWhenHeldLapIsThePrevious() {
		Revealed revealed = LapReveal.reveal(LAP_TWELVE, 13);

		assertThat(revealed).isEqualTo(new Revealed("1:24.594", "20.100", "40.200", "24.294",
				List.of(2049, 2051), List.of(2048), List.of(2064), 200, 180, 290));
	}

	@Test
	void revealsNothingOnASkippedLap() {
		// Lap 13 never came, so what is held belongs to lap 12 - two laps back from lap 14.
		assertThat(LapReveal.reveal(LAP_TWELVE, 14)).isEqualTo(Revealed.NONE);
	}

	@Test
	void revealsNothingOnTheFirstLap() {
		assertThat(LapReveal.reveal(null, 1)).isEqualTo(Revealed.NONE);
	}

	@Test
	void segmentsNullElementBecomesZero() {
		// Monaco 2023, driver 44, lap 34: OpenF1 left the first mini-sector of sector 1 empty.
		JsonNode lap34 = FixtureRace.lapOf(FixtureRace.read(9094, "laps"), 44, 34).orElseThrow();
		assertThat(HeldLap.of(lap34).segments1()).containsExactly(0, 2048, 2048, 2048, 2048, 2048);

		JsonNode odd = MAPPER.readTree("""
				{"lap_number": 5, "segments_sector_1": [2049, null, "2051", "yellow", {"a": 1}]}""");
		assertThat(HeldLap.of(odd).segments1()).containsExactly(2049, 0, 2051, 0, 0);
	}

	@Test
	void matchesTheArchiveForDriverFortyFourLapThirtyThree() {
		// Monaco 2023: driver 44's lap 33 is the fastest lap of the race, opened by the record of lap 34.
		JsonNode lap33 = FixtureRace.lapOf(FixtureRace.read(9094, "laps"), 44, 33).orElseThrow();

		Revealed revealed = LapReveal.reveal(HeldLap.of(lap33), 34);

		assertThat(revealed.lastLap()).isEqualTo("1:15.650");
		assertThat(revealed)
				.extracting(Revealed::sector1, Revealed::sector2, Revealed::sector3)
				.containsExactly("19.760", "35.647", "20.243");
		assertThat(revealed)
				.extracting(Revealed::i1Speed, Revealed::i2Speed, Revealed::stSpeed)
				.containsExactly(209, 193, 280);
		assertThat(revealed.segments1()).containsExactly(2049, 2049, 2048, 2049, 2049, 2051);
		assertThat(revealed.segments2()).containsExactly(2049, 2049, 2048, 2049, 2048, 2048, 2049, 2048, 2049, 2049);
		assertThat(revealed.segments3()).containsExactly(2048, 2049, 2048, 2048);
	}
}
