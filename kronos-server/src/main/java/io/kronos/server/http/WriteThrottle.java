package io.kronos.server.http;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * Bounds the number of in-flight (not yet committed or failed) client writes
 * across all write endpoints. Without it a client flood enqueues unbounded
 * tasks on the raft thread and grows pendingCommits without limit; past the
 * high-water mark the API sheds load with 429 instead.
 */
final class WriteThrottle {

    private final int limit;
    private final AtomicInteger inFlight = new AtomicInteger();

    WriteThrottle(int limit) {
        this.limit = limit;
    }

    /** Try to reserve a write slot; false when the high-water mark is reached. */
    boolean tryAcquire() {
        if (inFlight.incrementAndGet() > limit) {
            inFlight.decrementAndGet();
            return false;
        }
        return true;
    }

    void release() {
        inFlight.decrementAndGet();
    }
}
