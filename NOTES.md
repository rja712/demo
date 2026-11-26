# mcod-kv-store notes

## Requirements
- In-memory key-value store, many clients at once, one thread per client.
- SET (replaces), GET (value or not found), DELETE (reports whether the key existed). Keys and values are Strings.
- SET with TTL (positive whole seconds). An expired key behaves as if it does not exist.
- Transactions: BEGIN / COMMIT / ROLLBACK (to do).

## Assumptions
- Keys are non-null and non-empty; values are non-null; TTL is 1 to 10 years in seconds.
- Wall-clock time (`System.currentTimeMillis`) is good enough for TTL.
- A delete inside a transaction reports whether the key existed in that transaction's own view.

## Design choices
- `ConcurrentHashMap<String, Entry>`; each map call is already thread-safe, so there are no per-key locks.
- `ValueEntry(value, expiresAtMillis)` (a record); the expiry time is computed at SET time.
- Expired entries are removed with `map.remove(key, entry)`, so a newer SET is never deleted by mistake.
- `ExpiryWorker`: one daemon thread, every second, removes expired entries. Failures are caught so it keeps running.
- One `ReentrantReadWriteLock`: every operation takes the read lock (shared) and checks the shutdown flag inside it.
   This removes the check-then-act race.
- `KVStoreManager` is an eager singleton and the only way in. Creating it builds the `DataStore`, the `ExpiryWorker` (which starts itself), and adds a JVM shutdown hook. Upstream calls `KVStoreManager.getInstance()` and uses `get`, `set`, `delete` and `size` on it (`size` comes straight from `DataStore`).
- The manager owns the shutdown flag. Each operation checks the flag, then calls `DataStore`. `shutdown()` takes the write lock (so it waits for running operations), sets the flag, then stops the `ExpiryWorker`.
- `DataStore` owns the business rules: key and value checks, TTL, expiry and the read lock around the map calls.
- Objects are created with `new` in `KVStoreManagerTest (JUnit, src/test)` and passed in through constructors.

## Trade-offs
- Expired entries use memory for up to about one second until the sweeper runs; reads still treat them as missing.

## Out of scope
- Transactions (BEGIN / COMMIT / ROLLBACK): to do. There is no transaction code yet.
- Persistence, replication, networking or a command parser.
- Nested transactions, conflict detection, snapshot isolation.
- Eviction by memory size, metrics, configuration.
