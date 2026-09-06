package io.github.sever0x.opentelemetry.serving.store;

import jakarta.annotation.Nullable;

import java.time.Instant;

/**
 * One position change, already parsed out of the OpenF1 payload. The store takes domain records
 * rather than {@code RawEvent}, so it knows nothing about Kafka or about OpenF1 field names.
 *
 * <p>{@code runId} is which broadcast of the session produced it. The store compares the pair
 * {@code (runId, eventTime)}, so a second run of one session wins over the first whatever its event
 * time. {@code null} for records produced before the envelope carried the field.
 */
public record DriverPosition(long sessionKey, int driverNumber, int position, Instant eventTime,
                             @Nullable Instant runId) {}
