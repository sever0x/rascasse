package io.github.sever0x.opentelemetry.serving.web;

import io.github.sever0x.opentelemetry.data.storage.LocalBlobStore;
import io.github.sever0x.opentelemetry.data.storage.StorageKeyBuilder;
import io.github.sever0x.opentelemetry.data.storage.index.SessionIndex;
import io.github.sever0x.opentelemetry.data.storage.index.SessionIndexReader;
import io.github.sever0x.opentelemetry.serving.properties.ServingProperties;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.json.JsonMapper;

import java.io.ByteArrayInputStream;
import java.nio.file.Path;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** The picker's {@code sessionType} column comes off the archive index, not a guess from the name. */
class SessionCatalogTest {

	@TempDir
	Path archiveRoot;

	@Test
	void listsTheSessionTypeFromTheIndex() {
		LocalBlobStore blobStore = new LocalBlobStore(archiveRoot.toString());
		StorageKeyBuilder keyBuilder = new StorageKeyBuilder();
		JsonMapper mapper = JsonMapper.builder().findAndAddModules().build();

		SessionIndex index = new SessionIndex(SessionIndex.CURRENT_VERSION, "2026-09-11T00:00:00Z", List.of(
				new SessionIndex.Entry(9094, 1210, 2023, "Monaco", "Monte Carlo", "Monaco Grand Prix",
						"Race", "Race", "2023-05-28T13:00:00Z", "2023-05-28T15:00:00Z",
						"year=2023/meeting=1210_monaco_grand_prix/session=9094_race", true)));
		byte[] json = mapper.writeValueAsBytes(index);
		blobStore.putObject("test-bucket", keyBuilder.indexKey(), new ByteArrayInputStream(json), json.length);

		SessionIndexReader reader = new SessionIndexReader(blobStore, keyBuilder, mapper);
		ServingProperties properties = new ServingProperties();
		properties.setBucket("test-bucket");
		SessionCatalog catalog = new SessionCatalog(reader, properties);

		List<SessionSummary> sessions = catalog.listSessions();

		assertThat(sessions).singleElement().extracting(SessionSummary::sessionType).isEqualTo("Race");
	}
}
