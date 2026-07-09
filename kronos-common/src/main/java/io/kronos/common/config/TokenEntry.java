package io.kronos.common.config;

/**
 * A single API token with an optional expiry (item 160).
 * Format in config: {@code <token>} or {@code <token>:<expiryEpochMs>}.
 * A zero or negative expiry means "never expires".
 */
public record TokenEntry(String token, long expiryEpochMs) {

    /**
     * Parse a token string of the form {@code <token>} or {@code <token>:<expiryMs>}.
     * The suffix after the last {@code :} is treated as an expiry only when it consists
     * entirely of decimal digits (so tokens that happen to contain colons are not mangled).
     */
    public static TokenEntry parse(String raw) {
        if (raw == null || raw.isBlank()) {
            throw new IllegalArgumentException("token must not be blank");
        }
        int colon = raw.lastIndexOf(':');
        // Only treat as expiry if what follows the colon looks like a long (all digits)
        if (colon > 0) {
            String suffix = raw.substring(colon + 1);
            if (!suffix.isEmpty() && suffix.chars().allMatch(Character::isDigit)) {
                long expiry;
                try {
                    expiry = Long.parseLong(suffix);
                } catch (NumberFormatException e) {
                    return new TokenEntry(raw, 0L);
                }
                return new TokenEntry(raw.substring(0, colon), expiry);
            }
        }
        return new TokenEntry(raw, 0L);
    }

    /** Returns true if this token is currently valid (not expired). */
    public boolean isValid() {
        return expiryEpochMs <= 0 || System.currentTimeMillis() < expiryEpochMs;
    }
}
