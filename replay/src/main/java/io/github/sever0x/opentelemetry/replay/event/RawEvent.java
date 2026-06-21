package io.github.sever0x.opentelemetry.replay.event;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import tools.jackson.databind.JsonNode;

import java.time.Instant;

public class RawEvent {

	private StreamType streamType;

	private String key;

	private Instant time;

	private JsonNode payload;

	public RawEvent(StreamType streamType, String key, Instant time, JsonNode payload) {
		this.streamType = streamType;
		this.key = key;
		this.time = time;
		this.payload = payload;
	}

	public RawEvent() {
	}

	public StreamType getStreamType() {
		return streamType;
	}

	public void setStreamType(StreamType streamType) {
		this.streamType = streamType;
	}

	public String getKey() {
		return key;
	}

	public void setKey(String key) {
		this.key = key;
	}

	public Instant getTime() {
		return time;
	}

	public void setTime(Instant time) {
		this.time = time;
	}

	public JsonNode getPayload() {
		return payload;
	}

	public void setPayload(JsonNode payload) {
		this.payload = payload;
	}
}
