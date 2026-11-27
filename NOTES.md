# mcod-kv-store notes

## Requirements
- In-memory key-value store, many clients at once, one thread per client.
- SET (replaces), GET (value or not found), DELETE (reports whether the key existed). Keys and values are Strings.
- SET with TTL (positive whole seconds). An expired key behaves as if it does not exist.
- Transactions: all-or-nothing groups of get, set and delete.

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

- `KVStoreManager.initiateTransaction(Function<Transaction, R>)` creates a `Transaction` and passes it to the lambda. If the lambda finishes, the manager commits. If it throws, the changes are dropped. The lambda's result is returned.
- A `Transaction` keeps its changes in a private buffer (`LinkedHashMap`, with a marker for delete). `get` reads the buffer first, then the store. Nothing reaches the store until commit.
- Commit takes the write lock of the one `ReentrantReadWriteLock` and applies every change. Readers wait, so they see all of a commit or none of it.
- A finished `Transaction` throws if it is used again.

## Trade-offs
- Commit briefly blocks every other operation. Per-key locks in sorted order, or optimistic versions, would scale better but are more complex.
- A transaction does not notice if another client changed a key after it read it. The last commit wins.
- Expired entries use memory for up to about one second until the sweeper runs; reads still treat them as missing.

## Out of scope
- Text commands for transactions (BEGIN / COMMIT / ROLLBACK, parsing a command list): to do.
- Persistence, replication, networking or a command parser.
- Nested transactions, conflict detection, snapshot isolation.
- Eviction by memory size, metrics, configuration.
