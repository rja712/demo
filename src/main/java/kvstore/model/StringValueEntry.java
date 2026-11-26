package kvstore.model;

public class StringValueEntry extends ValueEntry<String> {

    private final String value;

    public StringValueEntry(String value) {
        super();
        this.value = value;
    }

    public StringValueEntry(String value, int ttlSeconds) {
        super(ttlSeconds);
        this.value = value;
    }

    @Override
    public String getValue() {
        return value;
    }
}
