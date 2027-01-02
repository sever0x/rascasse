package io.github.sever0x.rascasse.data.loader;

import io.github.sever0x.rascasse.data.storage.BlobStore;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * {@link BlobStore} backed by a map, so a loader test can read back every key the run wrote -
 * manifests, part files and the {@code .lock} markers - without touching the filesystem.
 *
 * <p>Keys are stored as {@code bucket + "/" + key}; {@link #list} returns them bucket-relative and
 * sorted, the same shape {@code LocalBlobStore} returns.
 */
final class InMemoryBlobStore implements BlobStore {

	private final Map<String, byte[]> objects = new LinkedHashMap<>();

	@Override
	public void putObject(String bucket, String key, InputStream data, long contentLength) {
		try (data) {
			objects.put(bucket + "/" + key, data.readAllBytes());
		} catch (IOException e) {
			throw new UncheckedIOException(e);
		}
	}

	@Override
	public InputStream getObject(String bucket, String key) {
		byte[] bytes = objects.get(bucket + "/" + key);
		if (bytes == null) {
			throw new IllegalStateException("No object at %s/%s".formatted(bucket, key));
		}
		return new ByteArrayInputStream(bytes);
	}

	@Override
	public boolean exists(String bucket, String key) {
		return objects.containsKey(bucket + "/" + key);
	}

	void delete(String bucket, String key) {
		objects.remove(bucket + "/" + key);
	}

	@Override
	public List<String> list(String bucket, String prefix) {
		String bucketPrefix = bucket + "/";
		return objects.keySet().stream()
				.filter(k -> k.startsWith(bucketPrefix))
				.map(k -> k.substring(bucketPrefix.length()))
				.filter(k -> k.startsWith(prefix))
				.sorted()
				.toList();
	}
}
