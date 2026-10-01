package io.github.sever0x.opentelemetry.processor;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.BroadcastTick;
import io.github.sever0x.opentelemetry.event.LapProgress;
import io.github.sever0x.opentelemetry.event.RawEvent;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.streams.test.TestRecord;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The live sectors: {@code LapProgressProcessor} holds each driver's open lap and opens a sector only on a
 * record of {@code broadcast.clock} whose playhead has passed the sector's end. Lap 33 of driver 44 in
 * the 2023 Monaco race starts at 13:45:17.725; sector 1 lasts 19.760 s and sector 2 35.647 s; lap 34
 * starts at 13:46:32.927, before lap 33's sectors add up to its end.
 */
class LapProgressProcessorTest {

	private static final long RACE = 9094;
	private static final Instant RUN = Instant.parse("2026-10-01T10:00:00Z");
	private static final Instant OLDER_RUN = RUN.minusSeconds(60);
	private static final List<JsonNode> LAPS = FixtureRace.read(RACE, "laps");

	private static final Instant SECTOR_1_END = Instant.parse("2023-05-28T13:45:37.485Z");
	private static final Instant SECTOR_2_END = Instant.parse("2023-05-28T13:46:13.132Z");
	private static final Instant LAP_34_START = Instant.parse("2023-05-28T13:46:32.927Z");

	@Test
	void sectorOneOpensWhenATickCarriesAPlayheadPastItsEnd() {
		try (ProcessorDriver driver = new ProcessorDriver()) {
			driver.pipe(lap(RUN, 44, 33));
			driver.tick(tick(RUN, SECTOR_1_END.minusMillis(1)));
			assertThat(driver.laps()).extracting(TestRecord::value)
					.singleElement().satisfies(progress -> {
						assertThat(progress.lapNumber()).isEqualTo(33);
						assertThat(progress.sectors()).containsExactly(null, null, null);
					});

			driver.tick(tick(RUN, SECTOR_1_END));
			List<TestRecord<String, LapProgress>> records = driver.laps();
			assertThat(records).singleElement().extracting(TestRecord::key).isEqualTo("9094:44");
			LapProgress progress = records.getFirst().value();
			assertThat(progress.sessionKey()).isEqualTo(RACE);
			assertThat(progress.driverNumber()).isEqualTo(44);
			assertThat(progress.runId()).isEqualTo(RUN);
			assertThat(progress.lapNumber()).isEqualTo(33);
			assertThat(progress.sectors()).containsExactly("19.760", null, null);
			assertThat(progress.segments()).containsExactly(List.of(2049, 2049, 2048, 2049, 2049, 2051), null, null);
		}
	}

	@Test
	void sectorTwoOpensLater() {
		try (ProcessorDriver driver = new ProcessorDriver()) {
			driver.pipe(lap(RUN, 44, 33));
			driver.tick(tick(RUN, SECTOR_2_END.minusMillis(1)));
			assertThat(driver.laps()).extracting(TestRecord::value).singleElement()
					.extracting(LapProgress::sectors).isEqualTo(Arrays.asList("19.760", null, null));

			driver.tick(tick(RUN, SECTOR_2_END));
			assertThat(driver.laps()).extracting(TestRecord::value).singleElement().satisfies(progress -> {
				assertThat(progress.sectors()).containsExactly("19.760", "35.647", null);
				assertThat(progress.segments().get(1)).hasSize(10);
				assertThat(progress.segments().get(2)).isNull();
			});
		}
	}

	@Test
	void sectorThreeOpensWithTheNextLap() {
		try (ProcessorDriver driver = new ProcessorDriver()) {
			driver.pipe(lap(RUN, 44, 33));
			driver.tick(tick(RUN, LAP_34_START.minusMillis(1)));
			assertThat(driver.laps()).extracting(TestRecord::value).singleElement()
					.extracting(LapProgress::sectors).isEqualTo(Arrays.asList("19.760", "35.647", null));

			driver.pipe(lap(RUN, 44, 34));
			// Past the end of lap 33's sector 3 (13:46:33.375): lap 33 is gone, the row of lap 34 shows it.
			driver.tick(tick(RUN, Instant.parse("2023-05-28T13:46:34Z")));
			assertThat(driver.laps()).extracting(TestRecord::value).singleElement().satisfies(progress -> {
				assertThat(progress.lapNumber()).isEqualTo(34);
				assertThat(progress.sectors()).containsExactly(null, null, null);
				assertThat(progress.segments()).containsExactly(null, null, null);
			});
		}
	}

	@Test
	void atMostOneRecordPerDriverPerTick() {
		try (ProcessorDriver driver = new ProcessorDriver()) {
			driver.pipe(lap(RUN, 44, 33));
			driver.pipe(lap(RUN, 1, 33));
			// Sectors 1 and 2 of both drivers are over by now: one record each, however many sectors it opens.
			driver.tick(tick(RUN, Instant.parse("2023-05-28T13:46:20Z")));
			List<TestRecord<String, LapProgress>> records = driver.laps();
			assertThat(records).extracting(TestRecord::key).containsExactlyInAnyOrder("9094:44", "9094:1");
			assertThat(records).extracting(TestRecord::value).allSatisfy(progress ->
					assertThat(progress.sectors().subList(0, 2)).doesNotContainNull());
			assertThat(records).filteredOn(record -> record.key().equals("9094:44")).singleElement()
					.extracting(record -> record.value().sectors()).isEqualTo(Arrays.asList("19.760", "35.647", null));

			// Nothing changed: nothing is sent again.
			driver.tick(tick(RUN, Instant.parse("2023-05-28T13:46:20.250Z")));
			assertThat(driver.laps()).isEmpty();
		}
	}

	@Test
	void versionGrowsWithEachRecordOfADriver() {
		try (ProcessorDriver driver = new ProcessorDriver()) {
			driver.pipe(lap(RUN, 44, 33));
			driver.tick(tick(RUN, SECTOR_1_END.minusMillis(1)));
			driver.tick(tick(RUN, SECTOR_1_END));
			driver.tick(tick(RUN, SECTOR_2_END));
			driver.pipe(lap(RUN, 44, 34));
			driver.tick(tick(RUN, LAP_34_START));

			assertThat(driver.laps()).extracting(record -> record.value().version()).containsExactly(1L, 2L, 3L, 4L);
		}
	}

	@Test
	void tickOfAnOlderRunIsDropped() {
		try (ProcessorDriver driver = new ProcessorDriver()) {
			driver.pipe(lap(RUN, 44, 33));
			driver.tick(tick(OLDER_RUN, SECTOR_2_END));
			assertThat(driver.laps()).isEmpty();

			// A lap of the older run is dropped too: the tick of the run still opens lap 33, not 34.
			driver.pipe(lap(OLDER_RUN, 44, 34));
			driver.tick(tick(RUN, SECTOR_1_END));
			assertThat(driver.laps()).extracting(TestRecord::value).singleElement()
					.extracting(LapProgress::lapNumber, LapProgress::runId).containsExactly(33, RUN);
		}
	}

	@Test
	void tickOfANewerRunForgetsTheLapsOfTheOldOne() {
		try (ProcessorDriver driver = new ProcessorDriver()) {
			driver.pipe(lap(OLDER_RUN, 44, 33));
			driver.tick(tick(RUN, SECTOR_2_END));
			assertThat(driver.laps()).isEmpty();
		}
	}

	@Test
	void noTickNoReveal() {
		try (ProcessorDriver driver = new ProcessorDriver()) {
			driver.pipe(lap(RUN, 44, 33));
			driver.pipe(lap(RUN, 44, 34));
			driver.pipe(lap(RUN, 1, 33));
			assertThat(driver.laps()).isEmpty();
		}
	}

	@Test
	void tickIsReadWhateverTypeHeaderReplayStamps() {
		try (ProcessorDriver driver = new ProcessorDriver()) {
			driver.pipe(lap(RUN, 44, 33));
			RecordHeaders headers = new RecordHeaders();
			headers.add("__TypeId__", "io.github.sever0x.opentelemetry.replay.NoSuchClass".getBytes(StandardCharsets.UTF_8));
			driver.tick(new TestRecord<>(String.valueOf(RACE), tick(RUN, SECTOR_1_END), headers, (Instant) null));
			assertThat(driver.laps()).extracting(TestRecord::value).singleElement()
					.extracting(progress -> progress.sectors().getFirst()).isEqualTo("19.760");
		}
	}

	private static BroadcastTick tick(Instant runId, Instant playhead) {
		return new BroadcastTick(RACE, runId, playhead);
	}

	private static RawEvent lap(Instant runId, int driverNumber, int lapNumber) {
		JsonNode payload = FixtureRace.lapOf(LAPS, driverNumber, lapNumber).orElseThrow();
		Instant start = OffsetDateTime.parse(payload.get("date_start").asString()).toInstant();
		return RawEvent.of(RACE, runId, StreamType.LAPS, start, payload);
	}
}
