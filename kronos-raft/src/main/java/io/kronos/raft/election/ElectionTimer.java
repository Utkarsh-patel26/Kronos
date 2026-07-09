package io.kronos.raft.election;

import java.security.SecureRandom;
import java.util.Random;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.IntSupplier;

/**
 * Randomised election timeout. When reset() is called the current pending timeout
 * is cancelled and a fresh one scheduled with a delay drawn uniformly from
 * [minMs, maxMs). The onTimeout callback fires on the supplied scheduler thread.
 *
 * <p>The {@code prioritySupplier} (returns 0-255) biases the sampled delay toward minMs:
 * priority=0 gives the original uniform distribution over the full [minMs, maxMs)
 * span; priority=255 always fires at exactly minMs. This lets higher-priority nodes
 * win elections more reliably without changing the protocol. The supplier is called
 * at each {@link #reset()} so priority changes take effect immediately.
 */
public final class ElectionTimer {

    private int minMs;
    private final int maxMs;
    private final IntSupplier prioritySupplier;
    // Seed from a high-entropy source so simultaneously-started nodes (same image,
    // same millisecond) draw independent timeouts and avoid split-vote storms.
    private final Random rng = new Random(
        new SecureRandom().nextLong() ^ System.nanoTime());
    private final ScheduledExecutorService scheduler;
    private final Runnable onTimeout;
    private ScheduledFuture<?> scheduled;

    /**
     * @param prioritySupplier supplies election priority 0-255 on each reset; higher
     *                         values bias the timeout closer to minMs so the node tends
     *                         to start elections sooner. Returns 0 for no preference.
     */
    public ElectionTimer(int minMs, int maxMs, IntSupplier prioritySupplier,
                         ScheduledExecutorService scheduler, Runnable onTimeout) {
        this.minMs            = minMs;
        this.maxMs            = maxMs;
        this.prioritySupplier = prioritySupplier;
        this.scheduler        = scheduler;
        this.onTimeout        = onTimeout;
    }

    /** Backward-compatible constructor without priority — defaults to no preference (0). */
    public ElectionTimer(int minMs, int maxMs,
                         ScheduledExecutorService scheduler, Runnable onTimeout) {
        this(minMs, maxMs, () -> 0, scheduler, onTimeout);
    }

    public void reset() {
        if (scheduled != null) {
            scheduled.cancel(false);
        }
        // span == 0 is a legal config (electionTimeoutMin == electionTimeoutMax);
        // Random.nextInt(0) throws IllegalArgumentException, so guard it. A fixed
        // timeout still works — randomisation only reduces the odds of split votes.
        int span = maxMs - minMs;
        // effectiveSpan shrinks as priority grows so high-priority nodes fire closer
        // to minMs. priority=0: full span (current behaviour); priority=255: fires at
        // exactly minMs (effectiveSpan rounds to 0).
        int priority = Math.max(0, Math.min(255, prioritySupplier.getAsInt()));
        int effectiveSpan = span <= 0 ? 0 : (span * (256 - priority) + 255) / 256;
        int delay = minMs + (effectiveSpan <= 0 ? 0 : rng.nextInt(effectiveSpan));
        scheduled = scheduler.schedule(onTimeout, delay, TimeUnit.MILLISECONDS);
    }

    /** The configured minimum election timeout in milliseconds. */
    public int minMs() { return minMs; }

    /**
     * Item 117 — update the effective minimum timeout for self-tuning. Raft-thread only.
     */
    public void setMinMs(int newMin) {
        this.minMs = Math.max(1, newMin);
    }

    public void stop() {
        if (scheduled != null) {
            scheduled.cancel(false);
            scheduled = null;
        }
    }
}
