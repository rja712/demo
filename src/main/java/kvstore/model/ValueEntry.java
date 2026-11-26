package kvstore.model;

public abstract class ValueEntry<T> {

    private static final long NO_EXPIRY = -1;

    private final long expiresAtMillis;

    protected ValueEntry() {
        this.expiresAtMillis = NO_EXPIRY;
    }

    protected ValueEntry(int ttlSeconds) {
        if (ttlSeconds <= 0) {
            throw new IllegalArgumentException("ttlSeconds must be positive");
        }
        this.expiresAtMillis = System.currentTimeMillis() + ttlSeconds * 1000L;
    }

    public abstract T getValue();

    public long getExpiresAtMillis() {
        return expiresAtMillis;
    }

    public boolean isExpired() {
        return expiresAtMillis != NO_EXPIRY && System.currentTimeMillis() >= expiresAtMillis;
    }
}
