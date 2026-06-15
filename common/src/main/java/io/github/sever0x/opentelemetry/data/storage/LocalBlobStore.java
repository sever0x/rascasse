package io.github.sever0x.opentelemetry.data.storage;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.List;
import java.util.stream.Stream;

public class LocalBlobStore implements BlobStore {

	private final Path rootDirectory;

	public LocalBlobStore(String rootDirectory) {
		this.rootDirectory = Path.of(rootDirectory);
	}

	@Override
	public void putObject(String bucket, String key, InputStream data, long contentLength) {
		Path target = resolve(bucket, key);
		try {
			Files.createDirectories(target.getParent());
			long written = Files.copy(data, target, StandardCopyOption.REPLACE_EXISTING);
			if (written != contentLength) {
				Files.deleteIfExists(target);
				throw new IllegalArgumentException("Expected %d bytes but wrote %d for %s/%s".formatted(contentLength, written, bucket, key));
			}
		} catch (IOException e) {
			throw new UncheckedIOException("Failed to store object %s/%s".formatted(bucket, key), e);
		}
	}

	@Override
	public InputStream getObject(String bucket, String key) {
		try {
			return Files.newInputStream(resolve(bucket, key));
		} catch (IOException e) {
			throw new UncheckedIOException("Failed to read object %s/%s".formatted(bucket, key), e);
		}
	}

	@Override
	public boolean exists(String bucket, String key) {
		return Files.exists(resolve(bucket, key));
	}

	@Override
	public List<String> list(String bucket, String prefix) {
		Path bucketDirectory = rootDirectory.resolve(bucket).normalize();
		if (!Files.isDirectory(bucketDirectory)) {
			return List.of();
		}
		try (Stream<Path> walk = Files.walk(bucketDirectory)) {
			return walk.filter(Files::isRegularFile)
					.map(p -> bucketDirectory.relativize(p).toString().replace('\\', '/'))
					.filter(key -> key.startsWith(prefix))
					.sorted()
					.toList();
		} catch (IOException e) {
			throw new UncheckedIOException("Failed to list objects %s/%s".formatted(bucket, prefix), e);
		}
	}

	private Path resolve(String bucket, String key) {
		Path bucketDirectory = rootDirectory.resolve(bucket).normalize();
		Path resolved = bucketDirectory.resolve(key).normalize();
		if (!resolved.startsWith(bucketDirectory)) {
			throw new IllegalArgumentException("Key escapes bucket directory: " + key);
		}
		return resolved;
	}
}
