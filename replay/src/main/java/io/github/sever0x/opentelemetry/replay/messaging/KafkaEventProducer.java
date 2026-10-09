package io.github.sever0x.opentelemetry.replay.messaging;

import io.github.sever0x.opentelemetry.data.storage.manifest.StreamType;
import io.github.sever0x.opentelemetry.event.BroadcastTick;
import io.github.sever0x.opentelemetry.event.RawEvent;
import io.github.sever0x.opentelemetry.event.Topics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Produces the broadcast into Kafka: topic {@code <type>.raw}, key per the stream's partition key; the
 * clock of the broadcast into {@code broadcast.clock}, keyed by the session key.
 * Sends are asynchronous and at-least-once ({@code acks=all}); delivery outcomes are tallied and
 * reported by {@link #flush()} at the end of the broadcast.
 */
@ConditionalOnProperty(name = "replay.sink", havingValue = "kafka", matchIfMissing = true)
@Component
public class KafkaEventProducer implements EventSink {

	private static final Logger LOG = LoggerFactory.getLogger(KafkaEventProducer.class);

	private final KafkaTemplate<String, Object> kafkaTemplate;

	/**
	 * Delivery tally of the broadcast running on <em>this</em> thread. The sink is a singleton shared by
	 * every broadcast, so counters on the instance would make each replay report the totals of all the
	 * ones before it - and, once two sessions run at once, each other's losses. {@code Orchestrator}
	 * gives every broadcast its own thread and calls both {@link #send} and {@link #flush} on it, so the
	 * tally rides along there and is dropped when the broadcast drains.
	 */
	private final ThreadLocal<Tally> tally = ThreadLocal.withInitial(Tally::new);

	public KafkaEventProducer(KafkaTemplate<String, Object> kafkaTemplate) {
		this.kafkaTemplate = kafkaTemplate;
	}

	@Override
	public void send(RawEvent event) {
		String topic = StreamType.byId(event.type()).topic();
		String key = event.driverNumber() != null ? String.valueOf(event.driverNumber()) : String.valueOf(event.sessionKey());
		Tally current = tally.get();
		kafkaTemplate.send(topic, key, event).exceptionally(ex -> {
			// A broker outage fails every in-flight record: log the first in full, then count the
			// rest so one bad minute cannot bury the run's own output under a million stack traces.
			if (current.failed.incrementAndGet() == 1) {
				LOG.error("Kafka send failed for topic {} key {}; further failures are counted, not logged", topic, key, ex);
			}
			return null;
		});
		// Counted after the call, not before: a synchronous failure (an unserializable payload, the
		// buffer exhausted past max.block.ms, a closed producer) never reaches the broker, and the
		// throw propagates - such a record must not leave the tally claiming it was handed over.
		current.attempted.incrementAndGet();
	}

	/**
	 * A tick is not a record of the session, so it stays out of the delivery count. A tick lost on the
	 * way to the broker is counted apart and reported by {@link #flush()}; the next one follows 250 ms
	 * later and carries the clock on. A send that fails at once (the buffer full past
	 * {@code max.block.ms}, a closed producer) throws out of here as it does for a record, and the run
	 * ends FAILED.
	 */
	@Override
	public void sendTick(BroadcastTick tick) {
		Tally current = tally.get();
		kafkaTemplate.send(Topics.BROADCAST_CLOCK, String.valueOf(tick.sessionKey()), tick).exceptionally(ex -> {
			current.ticksFailed.incrementAndGet();
			return null;
		});
	}

	/**
	 * Waits for the producer's buffer to drain - the callbacks above have all run by the time this
	 * returns - and states the outcome, so a broadcast that lost records says so instead of ending
	 * on a silent success.
	 */
	@Override
	public void flush() {
		kafkaTemplate.flush();
		Tally current = tally.get();
		tally.remove();

		long total = current.attempted.get();
		long lost = current.failed.get();
		long ticksLost = current.ticksFailed.get();
		if (ticksLost > 0) {
			LOG.warn("Broadcast finished: {} tick(s) of the broadcast clock were NOT delivered to Kafka", ticksLost);
		}
		if (lost > 0) {
			LOG.error("Broadcast finished: {} of {} record(s) were NOT delivered to Kafka", lost, total);
		} else {
			LOG.info("Broadcast finished: {} record(s) delivered to Kafka", total);
		}
	}

	/**
	 * One broadcast's delivery counters. {@code attempted} is only ever touched by the broadcast thread;
	 * {@code failed} and {@code ticksFailed} are written from the producer's callback thread, which {@code flush} joins with
	 * before reading.
	 */
	private static final class Tally {

		private final AtomicLong attempted = new AtomicLong();

		private final AtomicLong failed = new AtomicLong();

		private final AtomicLong ticksFailed = new AtomicLong();
	}
}
