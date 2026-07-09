package io.kronos.raft.membership;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.*;

class ConfigChangeCommandTest {

    @Test
    void addVoterRoundTrips() {
        byte[] encoded = ConfigChangeCommand.encode(
            ConfigChangeCommand.ADD_VOTER, "node-3", "10.0.0.4", 7003, 8083);

        assertThat(ConfigChangeCommand.isConfigChange(encoded)).isTrue();

        ConfigChangeCommand.Decoded d = ConfigChangeCommand.decode(encoded);
        assertThat(d.action()).isEqualTo(ConfigChangeCommand.ADD_VOTER);
        assertThat(d.nodeId()).isEqualTo("node-3");
        assertThat(d.host()).isEqualTo("10.0.0.4");
        assertThat(d.raftPort()).isEqualTo(7003);
        assertThat(d.httpPort()).isEqualTo(8083);
        assertThat(d.isAdd()).isTrue();
        assertThat(d.isRemove()).isFalse();
    }

    @Test
    void removeVoterRoundTrips() {
        byte[] encoded = ConfigChangeCommand.encode(
            ConfigChangeCommand.REMOVE_VOTER, "node-1", "", 0, 0);

        assertThat(ConfigChangeCommand.isConfigChange(encoded)).isTrue();

        ConfigChangeCommand.Decoded d = ConfigChangeCommand.decode(encoded);
        assertThat(d.action()).isEqualTo(ConfigChangeCommand.REMOVE_VOTER);
        assertThat(d.nodeId()).isEqualTo("node-1");
        assertThat(d.isRemove()).isTrue();
        assertThat(d.isAdd()).isFalse();
    }

    @Test
    void isConfigChangeReturnsFalseForKvCommands() {
        // KV PUT starts with 0x01
        assertThat(ConfigChangeCommand.isConfigChange(new byte[]{0x01, 0x00})).isFalse();
        // DELETE starts with 0x02
        assertThat(ConfigChangeCommand.isConfigChange(new byte[]{0x02, 0x00})).isFalse();
        // null and short buffers
        assertThat(ConfigChangeCommand.isConfigChange(null)).isFalse();
        assertThat(ConfigChangeCommand.isConfigChange(new byte[0])).isFalse();
        assertThat(ConfigChangeCommand.isConfigChange(new byte[]{0x52, 0x41})).isFalse();
    }

    @Test
    void magicDoesNotCollideWithVersionedHeader() {
        // Versioned KV commands start with 0xFF; MAGIC starts with 0x52 ("R")
        byte[] versionedCmd = {(byte) 0xFF, 0x01, 0x01};
        assertThat(ConfigChangeCommand.isConfigChange(versionedCmd)).isFalse();
    }

    @Test
    void decodeRequiresMagic() {
        byte[] badMagic = {0x00, 0x00, 0x00, 0x00, 0x01};
        assertThatThrownBy(() -> ConfigChangeCommand.decode(badMagic))
            .isInstanceOf(java.io.UncheckedIOException.class)
            .cause()
            .hasMessageContaining("not a config change entry");
    }

    @Test
    void nullHostBecomesEmptyOnEncode() {
        byte[] encoded = ConfigChangeCommand.encode(
            ConfigChangeCommand.ADD_VOTER, "n1", null, 7001, 8081);
        ConfigChangeCommand.Decoded d = ConfigChangeCommand.decode(encoded);
        assertThat(d.host()).isEmpty();
    }
}
