package io.kronos.server.http;

/**
 * Shared fault-injection state for debug endpoints (item 85).
 *
 * <p>Fields are {@code volatile} so changes from the POST handler on one HTTP thread
 * are immediately visible to the request pipeline on other HTTP threads. All fields
 * default to "disabled" (zero / false) so enabling debug mode has no effect until
 * an operator explicitly calls {@code POST /debug/delay} or {@code POST /debug/reset}.
 */
final class FaultInjector {

    /**
     * When non-zero, every non-health request is delayed by this many milliseconds
     * before handling begins. Set via {@code POST /debug/delay?ms=N}; reset to 0
     * via {@code POST /debug/reset} or {@code POST /debug/delay?ms=0}.
     */
    static volatile int injectDelayMs = 0;

    private FaultInjector() {}
}
