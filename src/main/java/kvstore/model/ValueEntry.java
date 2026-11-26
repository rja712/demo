package kvstore.model;

public interface ValueEntry<T> {

    T getValue();

    long getExpiresAtMillis();

    boolean isExpired();
}
