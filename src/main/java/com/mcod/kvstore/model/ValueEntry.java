package com.mcod.kvstore.model;

public record ValueEntry(String value, long expiresAt) {

    public static final long NO_EXPIRY = -1;
    private static final long MAX_TTL_SECONDS = 10L * 365 * 24 * 60 * 60;

    public static ValueEntry create(String value, Long ttlSeconds) {

        if (value == null) {
            throw new IllegalArgumentException("value must not be null");
        }

        if (ttlSeconds == null) {
            return new ValueEntry(value, NO_EXPIRY);
        }

        if (ttlSeconds <= 0 || ttlSeconds > MAX_TTL_SECONDS) {
            throw new IllegalArgumentException("ttlSeconds must be between 1 and " + MAX_TTL_SECONDS);
        }

        long expiresAt = System.currentTimeMillis() + ttlSeconds * 1000;
        return new ValueEntry(value, expiresAt);
    }

    public boolean isExpired() {
        if (expiresAt == NO_EXPIRY) {
            return false;
        }
        return System.currentTimeMillis() >= expiresAt;
    }
}
