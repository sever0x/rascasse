package io.github.sever0x.opentelemetry.data.storage;

import java.io.InputStream;

/**
 * Storage abstraction mirroring the operations of an S3-compatible object store
 * (bucket + key addressing). {@link LocalBlobStore} backs it with the local filesystem
 * today; an S3-backed implementation can be swapped in later without touching callers.
 */
public interface BlobStore {

	void putObject(String bucket, String key, InputStream data, long contentLength);

	InputStream getObject(String bucket, String key);

	boolean exists(String bucket, String key);
}
