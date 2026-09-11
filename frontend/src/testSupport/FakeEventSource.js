/**
 * A hand-written double for the browser `EventSource`, for `vi.stubGlobal('EventSource', ...)`.
 *
 * Keeps every instance created (`FakeEventSource.instances`) so a test can reach whichever
 * connection the hook opened, and lets a test fire a named SSE event or an error by hand instead of
 * running a real HTTP server.
 */
export class FakeEventSource {
	static CONNECTING = 0;
	static OPEN = 1;
	static CLOSED = 2;

	static instances = [];

	constructor(url) {
		this.url = url;
		this.readyState = FakeEventSource.CONNECTING;
		this.onerror = null;
		this.onopen = null;
		this.listeners = new Map();
		FakeEventSource.instances.push(this);
	}

	static reset() {
		FakeEventSource.instances = [];
	}

	addEventListener(type, handler) {
		const handlers = this.listeners.get(type) ?? [];
		handlers.push(handler);
		this.listeners.set(type, handlers);
	}

	removeEventListener(type, handler) {
		const handlers = this.listeners.get(type) ?? [];
		this.listeners.set(type, handlers.filter(candidate => candidate !== handler));
	}

	/** Fires a named SSE event with `data` encoded as JSON, as the real source would deliver it. */
	emit(type, data) {
		this.readyState = FakeEventSource.OPEN;
		const event = {data: JSON.stringify(data)};
		for (const handler of this.listeners.get(type) ?? []) {
			handler(event);
		}
	}

	/** Fires `onerror`. `closed` mirrors the browser giving up on the connection for good. */
	error(closed = true) {
		if (closed) {
			this.readyState = FakeEventSource.CLOSED;
		}
		this.onerror?.(new Event('error'));
	}

	close() {
		this.readyState = FakeEventSource.CLOSED;
	}
}
