package io.github.sever0x.opentelemetry.serving.web;

import io.github.sever0x.opentelemetry.data.storage.LocalBlobStore;
import io.github.sever0x.opentelemetry.data.storage.StorageKeyBuilder;
import io.github.sever0x.opentelemetry.data.storage.index.SessionIndex;
import io.github.sever0x.opentelemetry.data.storage.index.SessionIndexReader;
import io.github.sever0x.opentelemetry.serving.properties.ServingProperties;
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

	/**
	 * The end of the session comes off the index, as the loader copied it from OpenF1 - the practice
	 * clock counts down to it. The race distance is configuration: the data cannot give it.
	 */
	@Test
	void dateEndAndScheduledLapsComeFromConfiguration() {
		ServingProperties properties = new ServingProperties();
		properties.getSessions().getScheduledLaps().put(9094L, 78);
		SessionCatalog catalog = catalog(properties, race(), practice());

		List<SessionSummary> sessions = catalog.listSessions();

		assertThat(sessions).extracting(SessionSummary::dateEnd)
				.containsExactly("2023-05-28T15:00Z", "2023-05-26T12:30Z");
		assertThat(sessions).extracting(SessionSummary::scheduledLaps).containsExactly(78, null);
	}

	/** The shipped configuration carries the Monaco 2023 distance, 78 laps. */
	@Test
	void theShippedConfigurationSchedulesSeventyEightLapsForTheMonacoRace() throws IOException {
		StandardEnvironment environment = new StandardEnvironment();
		new YamlPropertySourceLoader().load("application.yaml", new ClassPathResource("application.yaml"))
				.forEach(environment.getPropertySources()::addLast);

		ServingProperties properties = Binder.get(environment).bind("serving", ServingProperties.class)
				.orElseThrow(() -> new IllegalStateException("No serving block in application.yaml"));

		assertThat(properties.getSessions().getScheduledLaps()).containsEntry(9094L, 78);
		assertThat(properties.getStream().getFeedSnapshotSize()).isEqualTo(100);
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

	private static SessionIndex.Entry practice() {
		return new SessionIndex.Entry(9087, 1210, 2023, "Monaco", "Monte Carlo", "Monaco Grand Prix",
				"Practice 1", "Practice", "2023-05-26T11:30Z", "2023-05-26T12:30Z",
				"year=2023/meeting=1210_monaco_grand_prix/session=9087_practice_1", true);
	}
}
