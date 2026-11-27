package com.mcod.kvstore.storage;

import java.util.function.Function;

public class TransactionManager {

    private final DataStore dataStore;
    private final IsolationLevel isolationLevel;

    public TransactionManager(DataStore dataStore, IsolationLevel isolationLevel) {
        this.dataStore = dataStore;
        this.isolationLevel = isolationLevel;
    }

    public <R> R run(Function<Transaction, R> work) {
        Transaction transaction = begin();
        try {
            R result = work.apply(transaction);
            transaction.commit();
            return result;
        } catch (RuntimeException error) {
            transaction.rollback();
            throw error;
        }
    }

    private Transaction begin() {
        return switch (isolationLevel) {
            case READ_UNCOMMITTED -> new ReadUncommittedTransaction(dataStore);
            case READ_COMMITTED -> new ReadCommittedTransaction(dataStore);
            case REPEATABLE_READ -> new RepeatableReadTransaction(dataStore);
            case SERIALIZABLE -> new SerializableTransaction(dataStore);
        };
    }
}
