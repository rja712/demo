package com.mcod.kvstore.model;

import java.util.concurrent.TimeUnit;

public record ValueEntry(String value, long expiresAt) {

    public static final long NO_EXPIRY = -1;
    private static final long MAX_TTL_SECONDS = 315_360_000L;

    public ValueEntry(String value, Long ttlSeconds) {
        if (value == null) {
            throw new IllegalArgumentException("value must not be null");
        }

        long expiresAt = NO_EXPIRY;
        if (ttlSeconds != null) {
            if (ttlSeconds <= 0 || ttlSeconds > MAX_TTL_SECONDS) {
                throw new IllegalArgumentException("ttlSeconds must be between 1 and " + MAX_TTL_SECONDS);
            }
            expiresAt = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(ttlSeconds);
        }

        this(value, expiresAt);
    }

    public boolean isExpired(Long now) {
        if (expiresAt == NO_EXPIRY) {
            return false;
        }
        return now >= expiresAt;
    }
}
