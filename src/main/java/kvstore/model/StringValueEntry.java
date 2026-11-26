package kvstore.model;

public class StringValueEntry implements ValueEntry<String> {

    private static final long NO_EXPIRY = -1;

    private final String value;
    private final long expiresAtMillis;

    public StringValueEntry(String value) {
        this.value = value;
        this.expiresAtMillis = NO_EXPIRY;
    }

    public StringValueEntry(String value, long ttlSeconds) {
        this.value = value;
        this.expiresAtMillis = System.currentTimeMillis() + ttlSeconds * 1000;
    }

    @Override
    public String getValue() {
        return value;
    }

    @Override
    public long getExpiresAtMillis() {
        return expiresAtMillis;
    }

    @Override
    public boolean isExpired() {
        return expiresAtMillis != NO_EXPIRY && System.currentTimeMillis() >= expiresAtMillis;
    }
}
