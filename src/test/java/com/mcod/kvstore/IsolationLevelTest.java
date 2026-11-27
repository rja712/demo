package com.mcod.kvstore;

import com.mcod.kvstore.storage.DataStore;
import com.mcod.kvstore.storage.ReadCommittedTransaction;
import com.mcod.kvstore.storage.ReadUncommittedTransaction;
import com.mcod.kvstore.storage.RepeatableReadTransaction;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;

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
