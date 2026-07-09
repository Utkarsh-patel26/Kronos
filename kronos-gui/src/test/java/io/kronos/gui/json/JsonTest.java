package io.kronos.gui.json;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JsonTest {

    @Test
    void parsesClusterResponse() {
        String body = "{\"nodeId\":\"n1\",\"role\":\"LEADER\",\"leaderId\":\"n1\","
            + "\"term\":4,\"commitIndex\":12,\"lastApplied\":12,"
            + "\"peers\":[{\"nodeId\":\"n2\",\"matchIndex\":12,\"nextIndex\":13,\"lagMs\":40},"
            + "{\"nodeId\":\"n3\",\"matchIndex\":11,\"nextIndex\":12,\"lagMs\":-1}]}";

        JsonNode root = Json.parse(body);

        assertThat(root.get("nodeId").asString("")).isEqualTo("n1");
        assertThat(root.get("role").asString("")).isEqualTo("LEADER");
        assertThat(root.get("term").asLong(-1)).isEqualTo(4);
        assertThat(root.get("commitIndex").asLong(-1)).isEqualTo(12);
        assertThat(root.get("peers").asList()).hasSize(2);
        assertThat(root.get("peers").asList().get(1).get("lagMs").asLong(0)).isEqualTo(-1);
    }

    @Test
    void handlesNullAndMissingFields() {
        JsonNode root = Json.parse("{\"leaderId\":null}");
        assertThat(root.get("leaderId").isNull()).isTrue();
        assertThat(root.get("missing").isNull()).isTrue();
        assertThat(root.get("missing").asString("fallback")).isEqualTo("fallback");
    }

    @Test
    void parsesEscapesAndArrays() {
        JsonNode root = Json.parse("{\"s\":\"a\\\"b\\n\",\"arr\":[1,2,3],\"flag\":true}");
        assertThat(root.get("s").asString("")).isEqualTo("a\"b\n");
        assertThat(root.get("arr").asList()).hasSize(3);
        assertThat(root.get("arr").asList().get(2).asLong(0)).isEqualTo(3);
        assertThat(root.get("flag").asBoolean(false)).isTrue();
    }

    @Test
    void rejectsMalformedInput() {
        assertThatThrownBy(() -> Json.parse("{\"a\":}")).isInstanceOf(JsonException.class);
        assertThatThrownBy(() -> Json.parse("{\"a\":1} junk")).isInstanceOf(JsonException.class);
    }

    @Test
    void parsesValidUnicodeEscape() {
        JsonNode root = Json.parse("{\"k\":\"\\u0041\"}");
        assertThat(root.get("k").asString("")).isEqualTo("A");
    }

    @Test
    void rejectsInvalidUnicodeEscapeAsJsonException() {
        // Non-hex digits in a \\u escape must surface as a JsonException, not leak a
        // raw NumberFormatException to the caller.
        assertThatThrownBy(() -> Json.parse("{\"k\":\"\\uZZZZ\"}"))
            .isInstanceOf(JsonException.class);
    }
}
