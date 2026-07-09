package io.kronos.cli;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** Unit tests for {@link KronosCli} argument handling and response parsing. */
class KronosCliTest {

    private static final String PUT_OP = "put";

    @Test
    void extractIndexReadsCommittedIndex() {
        assertThat(KronosCli.extractIndex("{\"status\":\"committed\",\"index\":47}")).isEqualTo(47);
    }

    @Test
    void extractIndexToleratesWhitespaceAndTrailingFields() {
        assertThat(KronosCli.extractIndex("{\"index\": 9 ,\"leader\":\"n1\"}")).isEqualTo(9);
    }

    @Test
    void extractIndexReturnsMinusOneWhenAbsent() {
        assertThat(KronosCli.extractIndex("{\"status\":\"committed\"}")).isEqualTo(-1);
    }

    @Test
    void noArgsIsUsageError() {
        assertThat(KronosCli.run(new String[0])).isEqualTo(2);
    }

    @Test
    void unknownCommandIsUsageError() {
        assertThat(KronosCli.run(new String[]{"frobnicate"})).isEqualTo(2);
    }

    @Test
    void helpExitsZero() {
        assertThat(KronosCli.run(new String[]{"help"})).isEqualTo(0);
    }

    @Test
    void putWithMissingValueIsError() {
        // Reaches argument validation before any network call; --server is unreachable
        // but the missing operand is detected first.
        assertThat(KronosCli.run(new String[]{"--server", "http://127.0.0.1:1", PUT_OP, "k"}))
            .isEqualTo(1);
    }

    // -----------------------------------------------------------------------
    // Batch operand parsing
    // -----------------------------------------------------------------------

    @Test
    void batchOpsTranslateToBase64Lines() {
        var lines = KronosCli.parseBatchOps(
            java.util.List.of(PUT_OP, "a", "1", "del", "b", PUT_OP, "c", "3"));

        assertThat(lines).containsExactly(
            "put " + b64("a") + " " + b64("1"),
            "del " + b64("b"),
            "put " + b64("c") + " " + b64("3"));
    }

    @Test
    void batchRejectsEmptyOps() {
        org.assertj.core.api.Assertions.assertThatThrownBy(
                () -> KronosCli.parseBatchOps(java.util.List.of()))
            .isInstanceOf(CliException.class);
    }

    @Test
    void batchRejectsPutMissingValue() {
        org.assertj.core.api.Assertions.assertThatThrownBy(
                () -> KronosCli.parseBatchOps(java.util.List.of(PUT_OP, "k")))
            .isInstanceOf(CliException.class)
            .hasMessageContaining(PUT_OP);
    }

    @Test
    void batchRejectsUnknownOp() {
        org.assertj.core.api.Assertions.assertThatThrownBy(
                () -> KronosCli.parseBatchOps(java.util.List.of("frob", "k")))
            .isInstanceOf(CliException.class)
            .hasMessageContaining("frob");
    }

    // -----------------------------------------------------------------------
    // JSON field extraction
    // -----------------------------------------------------------------------

    @Test
    void extractLongReadsNamedField() {
        assertThat(KronosCli.extractLong("{\"key\":\"k\",\"rev\":12,\"deleted\":false}", "rev"))
            .isEqualTo(12);
    }

    @Test
    void extractStringFieldReadsBase64Value() {
        assertThat(KronosCli.extractStringField("{\"value\":\"aGVsbG8=\",\"rev\":3}", "value"))
            .isEqualTo("aGVsbG8=");
    }

    @Test
    void extractStringFieldReturnsNullWhenAbsentOrNull() {
        assertThat(KronosCli.extractStringField("{\"value\":null}", "value")).isNull();
        assertThat(KronosCli.extractStringField("{}", "value")).isNull();
    }

    private static String b64(String s) {
        return java.util.Base64.getEncoder().encodeToString(
            s.getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }
}
