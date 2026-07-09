package io.kronos.raft.simulation;

import java.util.*;
import java.util.function.Consumer;

/**
 * Item 84 — in-memory message bus with controllable delivery, drop probability,
 * and partition support for deterministic simulation testing.
 *
 * Messages are enqueued with a target delivery time and dispatched in order by
 * {@link #tick(long)}. A seeded {@link Random} makes drop decisions reproducible.
 */
public final class SimulatedNetwork {

    private final SimulatedClock clock;
    private final Random rng;
    private final PriorityQueue<Message> queue =
        new PriorityQueue<>(Comparator.comparingLong(Message::deliverAtMs));
    private final Map<String, Consumer<Object>> handlers = new HashMap<>();

    /** Pairs of (nodeA, nodeB) between which messages are silently dropped. */
    private final Set<String> partitioned = new HashSet<>();

    private double dropProbability;
    private long   linkLatencyMs;

    public SimulatedNetwork(SimulatedClock clock, long seed) {
        this.clock = clock;
        this.rng   = new Random(seed);
    }

    /** Register the message handler for a node. */
    public void registerHandler(String nodeId, Consumer<Object> handler) {
        handlers.put(nodeId, handler);
    }

    /**
     * Fraction of messages to randomly drop (0.0 = none, 1.0 = all).
     * Applies independently to each message; uses the seeded RNG.
     */
    public void setDropProbability(double p) {
        this.dropProbability = p;
    }

    /** Simulated one-way link latency added to each message's delivery time. */
    public void setLinkLatencyMs(long ms) {
        this.linkLatencyMs = ms;
    }

    /** Partition {@code nodeId} from all other nodes (bidirectional). */
    public void partition(String nodeId) {
        partitioned.add(nodeId);
    }

    /** Heal all active partitions. */
    public void healPartitions() {
        partitioned.clear();
    }

    /** Enqueue a message for delivery at {@code clock.wallTimeMillis() + latency}. */
    public void send(String from, String to, Object payload) {
        if (partitioned.contains(from) || partitioned.contains(to)) {
            return;
        }
        if (dropProbability > 0.0 && rng.nextDouble() < dropProbability) {
            return;
        }
        queue.add(new Message(from, to, payload, clock.wallTimeMillis() + linkLatencyMs));
    }

    /**
     * Deliver all messages whose delivery time is {@code <= clock.wallTimeMillis()}.
     * Calls the registered handler for each recipient in delivery-time order.
     * Returns the number of messages delivered.
     */
    public int tick() {
        long now = clock.wallTimeMillis();
        int delivered = 0;
        while (!queue.isEmpty() && queue.peek().deliverAtMs() <= now) {
            Message msg = queue.poll();
            Consumer<Object> handler = handlers.get(msg.to());
            if (handler != null && !partitioned.contains(msg.to())) {
                handler.accept(msg.payload());
                delivered++;
            }
        }
        return delivered;
    }

    /** Number of messages currently queued (not yet delivered). */
    public int queueSize() {
        return queue.size();
    }

    public record Message(String from, String to, Object payload, long deliverAtMs) {}
}
