package io.github.sever0x.rascasse.data.loader;

import io.github.sever0x.rascasse.data.loader.api.model.Session;

import java.util.List;
import java.util.Optional;

/** Finds the qualifying that set a grid among the sessions of its meeting. */
final class GridSource {

	private GridSource() {
	}

	static Optional<Session> find(List<Session> meeting, String sessionName) {
		return meeting.stream()
				.filter(session -> sessionName.equals(session.sessionName()) && !Boolean.TRUE.equals(session.isCancelled()))
				.findFirst();
	}
}
