package io.kronos.server.http;

/**
 * Item 174 — Heap watermark backpressure. When used heap exceeds 85% of max
 * heap, write requests are shed with 429 to prevent an OOM cascade. Reads are
 * never blocked. The threshold is intentionally conservative: at 85% usage a GC
 * pause is likely imminent, so shedding new writes buys the JVM time to reclaim
 * memory before the node falls over.
 */
public final class HeapGuard {

    /** Fraction of max heap that triggers load-shedding. */
    private static final double THRESHOLD = 0.85;

    private HeapGuard() {}

    /**
     * Returns {@code true} when used heap is above the threshold and write
     * requests should be rejected. Cheap enough to call on every request.
     */
    public static boolean shouldShedLoad() {
        Runtime rt = Runtime.getRuntime();
        long used = rt.totalMemory() - rt.freeMemory();
        long max  = rt.maxMemory();
        // Avoid division by zero if max is Long.MAX_VALUE (unbounded heap)
        if (max == Long.MAX_VALUE || max <= 0) {
            return false;
        }
        return (double) used / max > THRESHOLD;
    }

    /** Bytes currently in use on the JVM heap. */
    public static long usedBytes() {
        Runtime rt = Runtime.getRuntime();
        return rt.totalMemory() - rt.freeMemory();
    }

    /** Configured max heap bytes. */
    public static long maxBytes() {
        return Runtime.getRuntime().maxMemory();
    }
}
