package io.github.sever0x.opentelemetry.replay.reader;

import java.util.ArrayList;
import java.util.List;

public class ManifestStream {

	private List<ResolvedStream> streams;

	public ManifestStream() {
		this.streams = new ArrayList<>();
	}

	public List<ResolvedStream> getStreams() {
		return streams;
	}

	public void setStreams(List<ResolvedStream> streams) {
		this.streams = streams;
	}
}
