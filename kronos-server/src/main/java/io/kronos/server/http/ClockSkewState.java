package io.kronos.server.http;

import java.util.Collections;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Item 173 — shared state for clock-skew monitoring.
 * The clock-monitor thread in NodeBootstrap records observed peer offsets here;
 * AdminHandler and MetricsHandler read them.
 */
public final class ClockSkewState {

    private static final ConcurrentMap<String, Long> peerOffsets = new ConcurrentHashMap<>();
    private static volatile boolean anyAlarm = false;
    private static final long DEFAULT_ALARM_MS = 5_000L;

    private ClockSkewState() {}

    /** Records the observed clock offset for a peer node (epoch-ms difference). */
    public static void recordOffset(String peerId, long offsetMs) {
        peerOffsets.put(peerId, offsetMs);
        long alarmMs = Long.getLong("kronos.clock.skew.alarm.ms", DEFAULT_ALARM_MS);
        // Recompute global alarm flag
        boolean alarm = false;
        for (long off : peerOffsets.values()) {
            if (Math.abs(off) > alarmMs) {
                alarm = true;
                break;
            }
        }
        anyAlarm = alarm;
    }

    /** Returns true if any peer's clock is skewed beyond the configured threshold. */
    public static boolean isAnyAlarm() { return anyAlarm; }

    /** Returns an unmodifiable view of all known peer offsets. */
    public static Map<String, Long> offsets() {
        return Collections.unmodifiableMap(peerOffsets);
    }
}
