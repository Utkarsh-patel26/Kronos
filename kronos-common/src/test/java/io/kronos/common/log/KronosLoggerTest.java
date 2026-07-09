package io.kronos.common.log;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The GUI log viewer in Phase 7 depends on this exact line format. Changes
 * here must be coordinated with the parser there.
 */
class KronosLoggerTest {

    private static final String TEST_LOGGER = "test";
    private static final String VISIBLE_MSG = "visible";

    private static final Pattern LINE = Pattern.compile(
        "^\\[[^]]+] \\[(DEBUG|INFO |WARN |ERROR)] \\[[^]]+] .*$");

    private ByteArrayOutputStream outBuf;
    private ByteArrayOutputStream errBuf;
    private KronosLogger.Level originalLevel;

    @BeforeEach
    void redirect() {
        originalLevel = KronosLogger.level();
        outBuf = new ByteArrayOutputStream();
        errBuf = new ByteArrayOutputStream();
        KronosLogger.setStreams(
            new PrintStream(outBuf, true, StandardCharsets.UTF_8),
            new PrintStream(errBuf, true, StandardCharsets.UTF_8));
        KronosLogger.setLevel(KronosLogger.Level.DEBUG);
    }

    @AfterEach
    void restore() {
        KronosLogger.setStreams(System.out, System.err);
        KronosLogger.setLevel(originalLevel);
    }

    @Test
    void infoLineMatchesFormat() {
        KronosLogger log = KronosLogger.named(TEST_LOGGER);
        log.info("hello %s", "world");

        String line = outBuf.toString(StandardCharsets.UTF_8).trim();
        assertThat(line).matches(LINE);
        assertThat(line).contains("[INFO ]").contains("[" + TEST_LOGGER + "]").contains("hello world");
    }

    @Test
    void warnAndErrorGoToStderr() {
        KronosLogger log = KronosLogger.named(TEST_LOGGER);
        log.warn("watch out");
        log.error("boom");

        String err = errBuf.toString(StandardCharsets.UTF_8);
        assertThat(err).contains("[WARN ]").contains("watch out");
        assertThat(err).contains("[ERROR]").contains("boom");
        assertThat(outBuf.toString(StandardCharsets.UTF_8)).isEmpty();
    }

    @Test
    void debugOmittedAtInfoLevel() {
        KronosLogger.setLevel(KronosLogger.Level.INFO);
        KronosLogger log = KronosLogger.named(TEST_LOGGER);
        log.debug("noisy");
        log.info(VISIBLE_MSG);

        String out = outBuf.toString(StandardCharsets.UTF_8);
        assertThat(out).doesNotContain("noisy").contains(VISIBLE_MSG);
    }

    @Test
    void perLoggerOverrideTakesPrecedenceOverGlobalLevel() {
        KronosLogger.setLevel(KronosLogger.Level.ERROR);
        KronosLogger.setLevel("chatty", KronosLogger.Level.DEBUG);
        try {
            KronosLogger.named("quiet").info("hidden");
            KronosLogger.named("chatty").debug(VISIBLE_MSG);

            String out = outBuf.toString(StandardCharsets.UTF_8);
            assertThat(out).contains(VISIBLE_MSG).doesNotContain("hidden");
        } finally {
            KronosLogger.setLevel("chatty", null);
        }
    }

    @Test
    void errorWithThrowableIncludesStackTrace() {
        KronosLogger log = KronosLogger.named(TEST_LOGGER);
        log.error("failed", new RuntimeException("root cause"));

        String err = errBuf.toString(StandardCharsets.UTF_8);
        assertThat(err).contains("failed")
            .contains("RuntimeException")
            .contains("root cause");
    }

    @Test
    void forClassUsesSimpleName() {
        KronosLogger log = KronosLogger.forClass(KronosLoggerTest.class);
        assertThat(log.name()).isEqualTo("KronosLoggerTest");
    }
}
