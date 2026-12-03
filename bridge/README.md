# Native subscription bridge

`IotdbSubscriptionBridge` wraps official Tree/Table Pull Consumers, using `autoCommit(false)`. It is a child process with a private pipe protocol; it does not open a server socket.

Build with JDK 17+ and `IOTDB_SUBSCRIPTION_CLASSPATH` pointing to a compatible SDK and its dependencies. `node build.js` writes `target/iotdb-bridge.jar`. Vendor SDK jars are not redistributed. The class is also runnable with Java source-file mode on a JDK.

Input is one bounded tab-separated line: numeric request id, operation, then base64 UTF-8 arguments. Base64 is framing, not encryption; pipes stay local to the Node-RED process. Output is one JSON object per line. SDK stdout is redirected away from the protocol; the parent drains but does not expose raw SDK logging. Passwords travel only in the init pipe message.

Supported private operations: init, poll, health, ack, close; unsubscribe exists for explicit maintenance/test cleanup, and is not exposed as a Node-RED message action. TimechoDB 2.0.12.1 implicitly unsubscribes on CLOSE and inactivity. The bridge attempts NACK before close, but this does not preserve group progress. Each poll result is one ACK unit; a batch can contain multiple server messages. A commit failure retains its pending batch. The last 1024 successful tokens are remembered for duplicate ACK idempotence within the same process.

The SDK can return empty polls after a transport failure. The bridge checks the protected `getAvailableDataNodeIds()` extension point before/after poll and before ACK; a separate health command covers paused and backpressured consumers. An empty provider set becomes CONNECTION_LOST instead of a healthy empty batch. This is verified against the matching 2.0.12.1 SDK; it is not a general cluster recovery or durable-offset guarantee.

The private progress/seekbegin/seekend/seekat/seekafter/release commands support recovery research only. They are not Node-RED input actions or a certified recovery mechanism. `Consumer` persists a restart interlock and stops on connection loss rather than automatically creating a new group tail. See the production-readiness document and the failing release-acceptance tests.

Batch row/byte limits, max in-flight batches, bounded Java heap, bounded command queue, process deadlines, EOF cleanup and forced termination bound resource use. A received batch over the configured limit is never committed. The SDK may transiently allocate a batch before its size can be inspected; a JVM memory failure closes the bridge. Uncommitted data still requires explicit recovery; server group progress is not guaranteed to survive close.
