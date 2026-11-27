package com.mcod.kvstore;

import com.mcod.kvstore.storage.DataStore;
import com.mcod.kvstore.storage.ReadCommittedTransaction;
import com.mcod.kvstore.storage.ReadUncommittedTransaction;
import com.mcod.kvstore.storage.RepeatableReadTransaction;
import com.mcod.kvstore.storage.SerializableTransaction;
import com.mcod.kvstore.storage.TransactionConflictException;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class IsolationLevelTest {
    private final DataStore dataStore = new DataStore();

    @Test
    void readUncommittedSeesUnsavedChangesAndRollsBack() {
        dataStore.set("k", "old", null);
        ReadUncommittedTransaction tx = new ReadUncommittedTransaction(dataStore);

        tx.set("k", "changed", null);
        tx.set("new", "value", null);

        assertEquals(Optional.of("changed"), dataStore.get("k"));
        assertEquals(Optional.of("value"), dataStore.get("new"));

        tx.rollback();

        assertEquals(Optional.of("old"), dataStore.get("k"));
        assertEquals(Optional.empty(), dataStore.get("new"));
    }

    @Test
    void readUncommittedRollbackKeepsWhatOthersWroteAfterUs() {
        dataStore.set("k", "old", null);
        dataStore.set("gone", "old", null);
        ReadUncommittedTransaction tx = new ReadUncommittedTransaction(dataStore);

        tx.set("k", "mine", null);
        tx.delete("gone");

        dataStore.set("k", "theirs", null);
        dataStore.set("gone", "theirs", null);

        tx.rollback();

        assertEquals(Optional.of("theirs"), dataStore.get("k"));
        assertEquals(Optional.of("theirs"), dataStore.get("gone"));
    }

    @Test
    void readCommittedHidesUnsavedChangesButSeesLatestCommitted() {
        dataStore.set("k", "1", null);
        ReadCommittedTransaction tx = new ReadCommittedTransaction(dataStore);

        tx.set("mine", "x", null);
        assertEquals(Optional.empty(), dataStore.get("mine"));
        assertEquals(Optional.of("1"), tx.get("k"));

        dataStore.set("k", "2", null);
        assertEquals(Optional.of("2"), tx.get("k"));

        tx.commit();
        assertEquals(Optional.of("x"), dataStore.get("mine"));
    }

    @Test
    void serializableStopsALostUpdate() {
        dataStore.set("x", "10", null);
        SerializableTransaction first = new SerializableTransaction(dataStore);
        SerializableTransaction second = new SerializableTransaction(dataStore);

        first.get("x");
        second.get("x");
        first.set("x", "first", null);
        second.set("x", "second", null);

        first.commit();

        assertThrows(TransactionConflictException.class, second::commit);
        assertEquals(Optional.of("first"), dataStore.get("x"));
    }

    @Test
    void serializableStopsReadSkew() {
        dataStore.set("road", "old road", null);
        dataStore.set("pin", "old pin", null);
        SerializableTransaction tx = new SerializableTransaction(dataStore);

        tx.get("road");
        dataStore.set("road", "new road", null);
        dataStore.set("pin", "new pin", null);
        tx.get("pin");

        assertThrows(TransactionConflictException.class, tx::commit);
    }

    @Test
    void serializableStopsAKeyThatAppearsAfterReadingItMissing() {
        SerializableTransaction tx = new SerializableTransaction(dataStore);

        assertEquals(Optional.empty(), tx.get("new"));
        dataStore.set("new", "here", null);

        assertThrows(TransactionConflictException.class, tx::commit);
    }

    @Test
    void serializableAllowsChangesToKeysItNeverRead() {
        dataStore.set("read", "1", null);
        SerializableTransaction tx = new SerializableTransaction(dataStore);

        tx.get("read");
        dataStore.set("other", "x", null);
        dataStore.set("blind", "theirs", null);
        tx.set("blind", "mine", null);
        tx.commit();

        assertEquals(Optional.of("mine"), dataStore.get("blind"));
    }

    @Test
    void repeatableReadKeepsTheFirstValueItRead() {
        dataStore.set("k", "1", null);
        RepeatableReadTransaction tx = new RepeatableReadTransaction(dataStore);

        assertEquals(Optional.of("1"), tx.get("k"));
        assertEquals(Optional.empty(), tx.get("missing"));

        dataStore.set("k", "2", null);
        dataStore.set("missing", "now here", null);

        assertEquals(Optional.of("1"), tx.get("k"));
        assertEquals(Optional.empty(), tx.get("missing"));
    }
}
