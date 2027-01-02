package io.github.sever0x.rascasse.data.storage;

public class StorageKeyBuilder {

	private static final String JSONL_GZ = ".jsonl.gz";

	// year=2023/meeting=1219_singapore
	public String meetingPrefix(MeetingCoordinates meeting) {
		return "year=%d/meeting=%d_%s".formatted(meeting.year(), meeting.meetingKey(), slug(meeting.meetingName()));
	}

	// year=2023/meeting=1219_singapore/session=9165_race
	public String sessionPrefix(SessionCoordinates session) {
		return meetingPrefix(session.meeting()) + "/session=%d_%s".formatted(session.sessionKey(), slug(session.sessionName()));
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
	public String simpleKey(SessionCoordinates session, String endpoint) {
		return resolve(session, simpleFile(endpoint));
	}

	// year=.../session=.../car_data/part-000.jsonl.gz
	public String partKey(SessionCoordinates session, String dir, int partIndex) {
		return resolve(session, partFile(dir, partIndex));
	}

	// full blob key for a path stored relative to the session directory in the manifest
	public String resolve(SessionCoordinates session, String relativeFile) {
		return sessionPrefix(session) + "/" + relativeFile;
	}

	// year=.../session=.../_manifest.json
	public String manifestKey(SessionCoordinates session) {
		return sessionPrefix(session) + "/_manifest.json";
	}

	// index/sessions.json  (at the bucket root - the catalogue of ingested sessions)
	public String indexKey() {
		return "index/sessions.json";
	}

	// year=2023/.lock  (marks every meeting of one year fully ingested)
	public String yearLockKey(int year) {
		return "year=%d/.lock".formatted(year);
	}

	// year=.../meeting=.../.lock  (marks one meeting fully ingested)
	public String meetingLockKey(MeetingCoordinates meeting) {
		return meetingPrefix(meeting) + "/.lock";
	}

	private String slug(String value) {
		return value.toLowerCase().replaceAll("[^a-z0-9]+", "_").replaceAll("_+$", "");
	}
}