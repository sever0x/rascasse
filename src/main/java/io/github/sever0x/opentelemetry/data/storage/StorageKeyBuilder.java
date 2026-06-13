package io.github.sever0x.opentelemetry.data.storage;

import io.github.sever0x.opentelemetry.data.loader.api.model.Meeting;
import io.github.sever0x.opentelemetry.data.loader.api.model.Session;
import org.springframework.stereotype.Component;

@Component
public class StorageKeyBuilder {

	private static final String JSONL_GZ = ".jsonl.gz";

	// year=2023/meeting=1219_singapore
	public String meetingPrefix(Meeting meeting) {
		return "year=%d/meeting=%d_%s".formatted(meeting.year(), meeting.meetingKey(), slug(meeting.meetingName()));
	}

	// year=2023/meeting=1219_singapore/session=9165_race
	public String sessionPrefix(Meeting meeting, Session session) {
		return meetingPrefix(meeting) + "/session=%d_%s".formatted(session.sessionKey(), slug(session.sessionName()));
	}

	// drivers.jsonl.gz  (relative to the session directory - stored in the manifest)
	public String simpleFile(String endpoint) {
		return endpoint + JSONL_GZ;
	}

	// car_data/part-000.jsonl.gz  (relative to the session directory - stored in the manifest)
	public String partFile(String dir, int partIndex) {
		return dir + "/part-%03d".formatted(partIndex) + JSONL_GZ;
	}

	// year=.../session=.../drivers.jsonl.gz
	public String simpleKey(Meeting meeting, Session session, String endpoint) {
		return resolve(meeting, session, simpleFile(endpoint));
	}

	// year=.../session=.../car_data/part-000.jsonl.gz
	public String partKey(Meeting meeting, Session session, String dir, int partIndex) {
		return resolve(meeting, session, partFile(dir, partIndex));
	}

	// full blob key for a path stored relative to the session directory in the manifest
	public String resolve(Meeting meeting, Session session, String relativeFile) {
		return sessionPrefix(meeting, session) + "/" + relativeFile;
	}

	// year=.../session=.../_manifest.json
	public String manifestKey(Meeting meeting, Session session) {
		return sessionPrefix(meeting, session) + "/_manifest.json";
	}

	// .lock  (at the bucket root - marks the entire ingestion complete)
	public String bucketLockKey() {
		return ".lock";
	}

	// year=.../meeting=.../.lock  (marks one meeting fully ingested)
	public String meetingLockKey(Meeting meeting) {
		return meetingPrefix(meeting) + "/.lock";
	}

	private String slug(String value) {
		return value.toLowerCase().replaceAll("[^a-z0-9]+", "_").replaceAll("_+$", "");
	}
}
