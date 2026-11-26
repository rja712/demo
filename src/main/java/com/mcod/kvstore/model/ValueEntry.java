package com.mcod.kvstore.model;

public record ValueEntry(String value, long expiresAtMillis) {
    public static final long NO_EXPIRY = -1;

    public boolean isExpired(long nowMillis) {
        if (expiresAtMillis == NO_EXPIRY) {
            return false;
        }
        return nowMillis >= expiresAtMillis;
    }
}
