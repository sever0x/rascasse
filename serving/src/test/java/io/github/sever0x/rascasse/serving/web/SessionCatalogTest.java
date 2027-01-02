package io.github.sever0x.rascasse.serving.web;

import io.github.sever0x.rascasse.data.storage.LocalBlobStore;
import io.github.sever0x.rascasse.data.storage.StorageKeyBuilder;
import io.github.sever0x.rascasse.data.storage.index.SessionIndex;
import io.github.sever0x.rascasse.data.storage.index.SessionIndexReader;
import io.github.sever0x.rascasse.serving.properties.ServingProperties;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.io.ClassPathResource;
import tools.jackson.databind.json.JsonMapper;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** The picker's columns come off the archive index, and the race distance off configuration. */
class SessionCatalogTest {

	@TempDir
	Path archiveRoot;

	@Test
	void listsTheSessionTypeFromTheIndex() {
		SessionCatalog catalog = catalog(new ServingProperties(), race(), practice());

		List<SessionSummary> sessions = catalog.listSessions();

		assertThat(sessions).extracting(SessionSummary::sessionType).containsExactly("Race", "Practice");
	}

	/** The end of the session comes off the index, as the loader copied it from OpenF1. */
	@Test
	void dateEndComesFromTheIndex() {
		assertThat(catalog(new ServingProperties(), race(), practice()).listSessions())
				.extracting(SessionSummary::dateEnd)
				.containsExactly("2023-05-28T15:00Z", "2023-05-26T12:30Z");
	}

	@Test
	void scheduledLapsByCircuitAndSessionName() {
		ServingProperties properties = scheduled(Map.of("Sakhir", Map.of("Race", 57)), Map.of());

		assertThat(catalog(properties, entry(11261, 2026, "Sakhir", "Race"),
				entry(11257, 2026, "Sakhir", "Qualifying"), entry(11377, 2026, "Baku", "Race")).listSessions())
				.extracting(SessionSummary::scheduledLaps).containsExactly(57, null, null);
	}

	@Test
	void bySessionOverridesByCircuit() {
		ServingProperties properties = scheduled(Map.of("Sakhir", Map.of("Race", 57)), Map.of(11261L, 50));

		assertThat(catalog(properties, entry(11261, 2026, "Sakhir", "Race"),
				entry(9472, 2024, "Sakhir", "Race")).listSessions())
				.extracting(SessionSummary::scheduledLaps).containsExactly(50, 57);
	}

	@Test
	void sprintHasItsOwnDistance() throws IOException {
		assertThat(catalog(shipped(), entry(11388, 2026, "Singapore", "Race"),
				entry(11275, 2026, "Miami", "Sprint"),
				entry(11379, 2026, "Singapore", "Sprint Qualifying")).listSessions())
				.extracting(SessionSummary::scheduledLaps).containsExactly(62, 19, null);
	}

	/** An entry with no circuit or no name must not fail the whole list. */
	@Test
	void anEntryWithNoCircuitOrNameHasNoDistance() {
		ServingProperties properties = scheduled(Map.of("Sakhir", Map.of("Race", 57)), Map.of());

		assertThat(catalog(properties, entry(1, 2026, null, "Race"), entry(2, 2026, "Sakhir", null)).listSessions())
				.extracting(SessionSummary::scheduledLaps).containsExactly(null, null);
	}

	@Test
	void monaco9094KeepsSeventyEight() throws IOException {
		ServingProperties properties = shipped();

		assertThat(catalog(properties, race(), practice()).listSessions())
				.extracting(SessionSummary::scheduledLaps).containsExactly(78, null);
		assertThat(properties.getStream().getFeedSnapshotSize()).isEqualTo(100);
	}

	/** Three sessions of 2026 were cut before their start: extra formation laps or rain. */
	@Test
	void theShippedConfigurationCarriesTheShortenedSessionsOf2026() throws IOException {
		assertThat(catalog(shipped(), entry(11291, 2026, "Montreal", "Race"), entry(11286, 2026, "Montreal", "Sprint"),
				entry(11383, 2026, "Singapore", "Sprint"), entry(11731, 2026, "Kuala Lumpur", "Race")).listSessions())
				.extracting(SessionSummary::scheduledLaps).containsExactly(68, 23, 20, 55);
	}

	/** The circuit names as OpenF1 spells them in {@code circuit_short_name}, the archive's circuit. */
	@Test
	void theShippedConfigurationCoversTheCircuitsOf2026() throws IOException {
		Map<String, Map<String, Integer>> byCircuit = shipped().getSessions().getScheduledLaps().byCircuit();

		assertThat(byCircuit).containsOnlyKeys("Austin", "Baku", "Catalunya", "Hungaroring", "Interlagos",
				"Jeddah", "Kuala Lumpur", "Las Vegas", "Lusail", "Madring", "Melbourne", "Mexico City", "Miami",
				"Monte Carlo", "Montreal", "Monza", "Sakhir", "Shanghai", "Silverstone", "Singapore",
				"Spa-Francorchamps", "Spielberg", "Suzuka", "Yas Marina Circuit", "Zandvoort");
		assertThat(byCircuit.values()).allSatisfy(laps -> assertThat(laps).containsKey("Race"));
		assertThat(byCircuit.entrySet().stream().filter(circuit -> circuit.getValue().containsKey("Sprint"))
				.map(Map.Entry::getKey))
				.containsExactlyInAnyOrder("Shanghai", "Miami", "Montreal", "Silverstone", "Zandvoort", "Singapore");
	}

	private static ServingProperties scheduled(Map<String, Map<String, Integer>> byCircuit, Map<Long, Integer> bySession) {
		ServingProperties properties = new ServingProperties();
		properties.getSessions().setScheduledLaps(new ServingProperties.ScheduledLaps(byCircuit, bySession));
		return properties;
	}

	/** The properties as the shipped {@code application.yaml} gives them. */
	private static ServingProperties shipped() throws IOException {
		StandardEnvironment environment = new StandardEnvironment();
		new YamlPropertySourceLoader().load("application.yaml", new ClassPathResource("application.yaml"))
				.forEach(environment.getPropertySources()::addLast);

		return Binder.get(environment).bind("serving", ServingProperties.class)
				.orElseThrow(() -> new IllegalStateException("No serving block in application.yaml"));
	}

	private SessionCatalog catalog(ServingProperties properties, SessionIndex.Entry... entries) {
		LocalBlobStore blobStore = new LocalBlobStore(archiveRoot.toString());
		StorageKeyBuilder keyBuilder = new StorageKeyBuilder();
		JsonMapper mapper = JsonMapper.builder().findAndAddModules().build();

		SessionIndex index = new SessionIndex(SessionIndex.CURRENT_VERSION, "2026-09-11T00:00:00Z", List.of(entries));
		byte[] json = mapper.writeValueAsBytes(index);
		blobStore.putObject("test-bucket", keyBuilder.indexKey(), new ByteArrayInputStream(json), json.length);

		properties.setBucket("test-bucket");
		return new SessionCatalog(new SessionIndexReader(blobStore, keyBuilder, mapper), properties);
	}

	/** The two entries as the archive's own index carries them. */
	private static SessionIndex.Entry race() {
		return new SessionIndex.Entry(9094, 1210, 2023, "Monaco", "Monte Carlo", "Monaco Grand Prix",
				"Race", "Race", "2023-05-28T13:00Z", "2023-05-28T15:00Z",
				"year=2023/meeting=1210_monaco_grand_prix/session=9094_race", true);
	}

	private static SessionIndex.Entry entry(long sessionKey, int year, String circuit, String sessionName) {
		return new SessionIndex.Entry(sessionKey, 1, year, "Country", circuit, "Grand Prix", sessionName, "Race",
				"2026-10-11T12:00Z", "2026-10-11T14:00Z", "path", true);
	}

	private static SessionIndex.Entry practice() {
		return new SessionIndex.Entry(9087, 1210, 2023, "Monaco", "Monte Carlo", "Monaco Grand Prix",
				"Practice 1", "Practice", "2023-05-26T11:30Z", "2023-05-26T12:30Z",
				"year=2023/meeting=1210_monaco_grand_prix/session=9087_practice_1", true);
	}
}
