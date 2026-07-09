package io.kronos.common.log;

import java.io.PrintStream;
import java.time.Instant;
import java.util.Locale;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Minimal structured stdout logger. No SLF4J, no Logback — we emit a fixed,
 * machine-parseable line format that the GUI log viewer (Phase 7) can
 * consume without an external library.
 *
 * <p>Line format:
 * <pre>{@code
 *   [<ISO-8601 timestamp>] [<LEVEL>] [<logger-name>] <message>
 * }</pre>
 *
 * <p>The level column is padded to 5 characters so parsers can rely on
 * fixed offsets.
 */
public final class KronosLogger {

    public enum Level {
        DEBUG, INFO, WARN, ERROR;

        String padded() {
            return switch (this) {
                case DEBUG -> "DEBUG";
                case INFO  -> "INFO ";
                case WARN  -> "WARN ";
                case ERROR -> "ERROR";
            };
        }
    }

    private static volatile Level globalLevel = resolveInitialLevel();
    private static volatile PrintStream out = System.out;
    private static volatile PrintStream err = System.err;

    /** Per-logger level overrides; when present, take precedence over {@link #globalLevel}. */
    private static final ConcurrentMap<String, Level> overrides = new ConcurrentHashMap<>();

    private final String name;

    /** Initial global level from the {@code kronos.log.level} system property (default INFO). */
    private static Level resolveInitialLevel() {
        String v = System.getProperty("kronos.log.level");
        if (v == null || v.isBlank()) {
            return Level.INFO;
        }
        try {
            return Level.valueOf(v.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            return Level.INFO;
        }
    }

    private KronosLogger(String name) {
        this.name = name;
    }

    public static KronosLogger forClass(Class<?> clazz) {
        return new KronosLogger(clazz.getSimpleName());
    }

    public static KronosLogger named(String name) {
        return new KronosLogger(name);
    }

    public static void setLevel(Level level) {
        globalLevel = level;
    }

    public static Level level() {
        return globalLevel;
    }

    /** Override the level for one logger (by name), e.g. raise RaftNode to DEBUG. */
    public static void setLevel(String loggerName, Level level) {
        if (level == null) {
            overrides.remove(loggerName);
        } else {
            overrides.put(loggerName, level);
        }
    }

    /** The level actually in effect for this logger (its override, else the global level). */
    public Level effectiveLevel() {
        return overrides.getOrDefault(name, globalLevel);
    }

    /** Redirect output streams — used by tests to capture lines. */
    public static void setStreams(PrintStream stdout, PrintStream stderr) {
        out = stdout;
        err = stderr;
    }

    public String name() {
        return name;
    }

    public void debug(String msg, Object... args) { log(Level.DEBUG, msg, args, null); }
    public void info(String msg, Object... args)  { log(Level.INFO,  msg, args, null); }
    public void warn(String msg, Object... args)  { log(Level.WARN,  msg, args, null); }

    public void error(String msg, Object... args) { log(Level.ERROR, msg, args, null); }
    public void error(String msg, Throwable t)    { log(Level.ERROR, msg, new Object[0], t); }

    private void log(Level lvl, String msg, Object[] args, Throwable t) {
        if (lvl.ordinal() < effectiveLevel().ordinal()) {
            return;
        }

        String rendered;
        if (args.length == 0) {
            rendered = msg;
        } else {
            try {
                rendered = String.format(Locale.ROOT, msg, args);
            } catch (RuntimeException e) {
                // A bad format string / arg-type mismatch must never take down the
                // caller — logging is invoked on the Raft and selector hot paths.
                rendered = msg + " [log-format-error: " + e.getMessage() + "]";
            }
        }
        String line = String.format(
            Locale.ROOT,
            "[%s] [%s] [%s] %s",
            Instant.now(),
            lvl.padded(),
            name,
            rendered);

        PrintStream stream = (lvl == Level.ERROR || lvl == Level.WARN) ? err : out;
        stream.println(line);

        if (t != null) {
            t.printStackTrace(stream);
        }
    }
}
