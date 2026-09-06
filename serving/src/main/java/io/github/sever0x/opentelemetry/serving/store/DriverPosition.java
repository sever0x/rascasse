package io.github.sever0x.opentelemetry.serving.store;

import java.time.Instant;

/**
 * One position change, already parsed out of the OpenF1 payload. The store takes domain records
 * rather than {@code RawEvent}, so it knows nothing about Kafka or about OpenF1's field names.
 */
public record DriverPosition(long sessionKey, int driverNumber, int position, Instant eventTime) {}
