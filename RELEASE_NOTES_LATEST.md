**Download from TypeDB Package Repository:**

[Distributions for 3.16.0-rc1](https://cloudsmith.io/~typedb/repos/public-release/packages/?q=name%3A%5Etypedb-all+version%3A3.16.0-rc1)

**Pull the Docker image:**

```docker pull typedb/typedb:3.16.0-rc1```


## New Features
- **Introduce logged events tracking**
  
  Introduce logged events that can be used for detailed logging of actions (e.g., audit logs) in the extensions of TypeDB.
  
  The events are created for network calls and their results (e.g., a transaction close action can be user-called
  or forced by an error).
  
  These events could be fetched through implementing the new `EventLogger` trait:
  ```rust
  pub trait EventLogger: Debug + Send + Sync {
      fn is_enabled(&self) -> bool;
  
      fn description(&self) -> Option<String>;
  
      fn record(&self, event: LoggedEvent<'_>) -> EventAdmission;
  }
  ```
  
  TypeDB itself ships only a no-op event logger and writes no such log. Three things change for every server along the way to make the events clear:
  
  - **Usernames are limited to 255 bytes.** There was no length limit. Longer names can no longer be created or signed
    in with.
  - **An HTTP commit is no longer cut off by the request timeout.** A commit cannot be interrupted, so the client could
    be told "timeout" for a commit that then succeeded. While the request waits for its turn it is still bounded by the
    transaction's own timeout (the transaction closes and the request fails); once the commit starts, it runs to its
    result. Which is now the same as for gRPC transactions.
  - **An HTTP request that has ended is not run.** If the client drops a request (or it times out) while it is still
    queued behind another one in its transaction, the server skips it instead of running a query nobody waits for.
  
  
- **Introduce database properties file**
  Introduces a yaml properties file for each database which stores a database_id (u64), and tracks the version of the WAL & Storage to determine compatibility with the server.
  
  
  

## Bugs Fixed
- **Revert "Use range deletes in MVCC cleanup", force compaction instead**
  
  Replace range-deletes with point deletes and forced compaction.
  
  
- **Make DatabaseUid a UUID derived from name**
  DatabaseUid is now deterministically derived from the name of the database.
  
  
- **Update relation indices after relation cleanup on schema commit**
  
  Fix phantom answers after schema transactions that leave a relation without players. When such a relation was itself a role player of another relation, queries matching two roles of that other relation kept returning the deleted relation.
  
  
- **Use range deletes in MVCC cleanup**
  
  Use rocksdb range deletes during cleanup rather than point deletes to reduce performance impact of bulk deletes.
  
  Additionally, fix full cleanup triggering when none is required.
  
  
- **Unblock shutdown if the shutdown announcement cannot be printed**
  
  Fix a bug where the server could not be stopped by SIGTERM or SIGINT if nobody read its standard output and the output buffer was full.
  
  The server starts the shutdown only after printing `Received SIGTERM. Initiating shutdown...`. If that print blocked, neither the shutdown nor a forcing signal had any effect, and only SIGKILL could stop the server. Now the server waits for the message for at most one second and proceeds without it.
  
  
- **Fix execution interrupt crash on shutdown**
  
  Fix a panic of a running query when its transaction's service is dropped without interrupting it.
  
  A query checks for interrupts through a channel owned by its transaction's service. If the service is dropped while the query is still running, the channel closes, and the check hits an `unreachable!`:
  
  ```
  internal error: entered unreachable code: Unexpected interrupt signal state. They should never be closed before cleaning up the receivers.
  ```
  
  This happens when the server's runtime is dropped while a query runs on a blocking thread, for example when TypeDB Cluster shuts down because of a semi-external to the server reason (e.g., audit logging failure). The process then ended with a panic in the middle of its shutdown instead of finishing it, and it's quite simple to fire it with future extensions.
  
  
- **Fix double quoting in config errors**
  
  Fix the path in the error about a config file that cannot be read to quote it only once.
  
  ```
  # before
  Error reading from config file: [CFG1] Error reading config file '"/opt/typedb/missing.yml"'.
  Cause:
        Os { code: 2, kind: NotFound, message: "No such file or directory" }
  
  # now
  Error reading from config file: [CFG1] Error reading config file '/opt/typedb/missing.yml'.
  Cause:
        Os { code: 2, kind: NotFound, message: "No such file or directory" }
  ```
  
  

## Code Refactors
- **Change database properties versions to 1.0 in place of 1.1**
  Change versions of WAL encoding, Storage encoding, and database properties file to 1.0 instead of 1.1.
  
  
- **Record gRPC stream ends as requested closes**
  
  Record a gRPC transaction that its client closes as a requested close, not as a forced one.
  
  The drivers close a transaction by ending its request stream, so they do not send a close request. The server treated every end of the stream as a forced close with the reason `ConnectionEnd`, so every ordinary `transaction.close()` appeared in the logged events as a lost connection, and a real loss of connection could not be told apart.
  
  Now a request stream that the client ends is a requested close, and `ConnectionEnd` is left for a stream that breaks. 
  
  

## Other Improvements
