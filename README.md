# Module 8 - High Level Networking: Rust gRPC

## Reflections

### 1. Key differences between unary, server streaming, and bi-directional streaming RPC, and suitable scenarios

**Unary** involves a single request and a single response — the simplest form, equivalent to a regular function call over the network. It is best suited for operations that are inherently atomic and have a bounded result: user authentication, fetching a single record from a database, submitting a payment, or any computation where one input yields one output.

**Server streaming** involves a single request from the client, after which the server pushes a sequence of responses over time. This is ideal when the result set is large or arrives incrementally: retrieving transaction history, downloading a large file in chunks, pushing real-time stock price updates, or streaming log lines from a running process. The client makes one request and then reads a stream until it is exhausted.

**Bi-directional streaming** allows both client and server to send a stream of messages independently over a single long-lived connection. This is the right choice when both parties need to communicate continuously and reactively: chat applications, collaborative editing, real-time analytics dashboards where the client sends query refinements while the server pushes results, or gaming sessions where player inputs and game state flow in both directions simultaneously.

The key decision factor is the cardinality of the conversation: one-to-one → unary, one-to-many (server side) → server streaming, many-to-many → bidirectional streaming.

---

### 2. Security considerations in a Rust gRPC service regarding authentication, authorization, and data encryption

**Data encryption** is the baseline concern. gRPC runs over HTTP/2, which by default in development uses plaintext (`http://`). In production, TLS must be enabled — tonic supports this via `rustls` or `openssl`. Every channel between client and server should use `https://` with a valid certificate, and mutual TLS (mTLS) should be considered for service-to-service communication to authenticate both parties at the transport layer.

**Authentication** at the application layer is typically handled by interceptors. A common pattern is to attach a JWT or API key in gRPC metadata (headers), validate it in a server-side interceptor before the RPC handler runs, and reject unauthenticated requests with `Status::unauthenticated`. In Rust with tonic, this is done using `tower` middleware layers.

**Authorization** goes one step further: even authenticated users should only access resources they are permitted to. Role-based access control (RBAC) or attribute-based access control should be enforced per RPC method in the service implementation or via a dedicated interceptor that checks the caller's permissions against the requested method.

Additional considerations: input validation on all protobuf message fields at service boundaries (protobuf does not enforce constraints beyond types), rate limiting to prevent abuse (via tower's rate-limit layer), and keeping dependencies up to date to avoid known CVEs in tonic, hyper, and h2.

---

### 3. Potential challenges with bidirectional streaming in Rust gRPC, especially in chat applications

**Backpressure and channel buffer sizing**: The MPSC channel buffer (set to 10 in this tutorial) controls how many in-flight messages the server can queue. If the consumer (client receiving responses) is slower than the producer, the channel fills up and `tx.send()` will block or return an error. Choosing the right buffer size requires understanding expected traffic patterns.

**Error propagation across stream boundaries**: When a client disconnects mid-stream, `stream.message().await` returns `None` or an error. The server must handle this gracefully — the `unwrap_or_else(|_| None)` pattern in the tutorial absorbs errors silently, which is fine for demo purposes but in production you'd want to log and clean up resources explicitly.

**Half-close semantics**: In gRPC, either side can signal the end of their sending stream (half-close) without closing the receiving side. Handling half-close correctly — ensuring the server finishes sending replies even after the client stops sending — adds complexity that is easy to get wrong.

**Lifetime and ownership in async tasks**: Rust's ownership model means data passed into `tokio::spawn` must be `'static`. This forces clones or `Arc`-wrapping of shared state, adding overhead. In a real chat service with user sessions, managing shared mutable state across concurrent async tasks requires `Arc<Mutex<T>>` or message-passing patterns.

**Resource leaks**: Each bidirectional stream spawns a task. If streams are not properly cancelled or cleaned up, long-running services can accumulate tasks and exhaust resources.

---

### 4. Advantages and disadvantages of `tokio_stream::wrappers::ReceiverStream` for streaming responses

**Advantages:**
- Provides a clean bridge between Tokio's MPSC `Receiver` and the `Stream` trait that tonic expects, with minimal boilerplate.
- Integrates naturally with the Tokio ecosystem — the producer side uses familiar async channel semantics (`tx.send().await`), making the code easy to reason about.
- Works well with `tokio::spawn` to decouple production and consumption, enabling the server to begin responding while still generating more data.
- The bounded channel provides implicit backpressure: the producer blocks when the buffer is full, preventing unbounded memory growth.

**Disadvantages:**
- Introduces an extra allocation and synchronization overhead (the MPSC channel) compared to implementing a `Stream` directly.
- Buffer size must be tuned manually — too small causes unnecessary blocking, too large wastes memory and delays backpressure signals.
- `ReceiverStream` does not support cancellation signals back to the producer. If the client disconnects, the spawned task continues filling the channel until it is dropped or the send fails.
- Not zero-copy: each message is heap-allocated and moved through the channel, which adds latency for high-throughput, low-latency use cases.

---

### 5. Ways to structure Rust gRPC code for reuse and modularity

**Separate service implementations into dedicated modules or files**: Instead of putting all service structs in one file, each service (payment, transaction, chat) should live in its own module (e.g., `src/services/payment.rs`). This makes each service independently testable and navigable.

**Extract shared infrastructure**: Connection setup, interceptor chains, and error-handling helpers should live in a `src/common.rs` or similar module rather than being duplicated per service.

**Use traits for business logic boundaries**: The gRPC service trait (e.g., `PaymentService`) is the interface, but the actual payment logic (database calls, validation) should live behind a separate application-layer trait. This decouples the gRPC transport layer from business logic, making unit testing possible without spinning up a gRPC server.

**Centralize proto-generated code**: The `pub mod services { tonic::include_proto!("services"); }` block appears in both `grpc_server.rs` and `grpc_client.rs`. It should be in a shared library crate (or a `src/lib.rs`) that both binaries depend on.

**Use dependency injection for service state**: Services like `MyPaymentService` should accept their dependencies (database connections, config) via constructor rather than accessing globals, enabling easy testing and configuration.

---

### 6. Additional steps for more complex payment processing in `MyPaymentService`

The current implementation immediately returns `success: true` for any request. A production payment service would need:

- **Idempotency key handling**: Clients must be able to safely retry failed requests. The server should accept a unique idempotency key per payment and deduplicate retries by checking a persistent store before processing.
- **Database persistence**: Each payment must be recorded in a transactional database. The service needs a connection pool (e.g., `sqlx`) and must handle transaction rollback on failure.
- **Payment gateway integration**: The actual charge happens via an external API (Stripe, Midtrans, etc.). This introduces async HTTP calls, partial failure scenarios, and webhook callbacks.
- **Input validation**: The request fields (`user_id`, `amount`) need validation — negative amounts, empty user IDs, and excessively large amounts should be rejected with `Status::invalid_argument`.
- **Audit logging**: Every payment attempt, success, and failure must be logged with enough detail for dispute resolution and compliance.
- **Rate limiting and fraud detection**: A single user should not be able to submit hundreds of payment requests per second.
- **Error mapping**: Gateway errors, database errors, and validation errors each map to different gRPC status codes (`INTERNAL`, `INVALID_ARGUMENT`, `RESOURCE_EXHAUSTED`, etc.).

---

### 7. Impact of gRPC adoption on distributed system architecture and interoperability

gRPC enforces a **contract-first design** through Protocol Buffers. Teams must agree on the `.proto` schema before writing any code, which improves API discipline but adds a design ceremony step. The schema also becomes the authoritative documentation.

**Code generation** across multiple languages (Rust, Go, Python, Java, etc.) from the same `.proto` file is a major architectural benefit: it eliminates hand-written serialization code and ensures all services agree on the wire format, reducing integration bugs at service boundaries.

**Connection multiplexing** via HTTP/2 means a single TCP connection can carry many concurrent RPC streams, which reduces the connection overhead seen with REST over HTTP/1.1 in high-RPC-rate microservice meshes.

**Interoperability** with non-gRPC clients (e.g., browsers, third-party integrations) is the main friction point. Browsers cannot directly call gRPC services — `grpc-web` or a REST transcoding gateway (like `grpc-gateway` or tonic's `grpc-web` feature) is needed. This means gRPC is better suited for internal service-to-service communication than for public-facing APIs.

Schema evolution requires discipline: adding fields is safe (new fields are ignored by older clients), but removing or renumbering fields is a breaking change. This demands versioned APIs and coordinated rollouts in multi-team environments.

---

### 8. HTTP/2 (gRPC) vs HTTP/1.1 vs HTTP/1.1 with WebSocket for REST APIs

**HTTP/2 advantages**: Multiplexing allows many concurrent requests over a single connection without head-of-line blocking at the HTTP layer. Header compression (HPACK) reduces overhead for chatty APIs. Native server push capability. Binary framing is more efficient to parse than HTTP/1.1's text format.

**HTTP/2 disadvantages**: More complex to debug (binary, not human-readable without tooling). Head-of-line blocking still occurs at the TCP layer (addressed by QUIC/HTTP/3). Requires TLS in most real-world deployments, adding handshake overhead.

**HTTP/1.1 advantages**: Universally supported, simple to debug with `curl` or browser dev tools, no special client library required. Well-understood caching semantics and load balancer support.

**HTTP/1.1 disadvantages**: One request per connection (or pipelining with its limitations), verbose text headers repeated on every request, no native streaming.

**HTTP/1.1 + WebSocket advantages**: Full-duplex real-time communication with broad browser support, relatively simple protocol upgrade, works through most proxies.

**HTTP/1.1 + WebSocket disadvantages**: No built-in schema or typing — the application layer must define and maintain its own message format. No standard request-response correlation. Load balancing stateful WebSocket connections is complex. WebSocket is not HTTP; standard HTTP middleware (caching, auth headers, etc.) does not apply.

**Summary**: gRPC/HTTP/2 wins on performance and type safety for internal microservices. HTTP/1.1 REST wins on simplicity and universal compatibility for external APIs. WebSocket fills the gap for browser-based real-time features where gRPC cannot reach.

---

### 9. REST request-response model vs gRPC bidirectional streaming for real-time communication

REST APIs are inherently **request-driven**: the client must initiate every exchange. Achieving real-time behavior requires polling (repeated HTTP requests at intervals) or long-polling (holding a connection open until an event occurs). Both approaches waste resources and introduce latency.

Server-Sent Events (SSE) improve the server→client direction but are still one-directional and layered on top of HTTP/1.1 semantics.

gRPC bidirectional streaming creates a **persistent, full-duplex channel** from the first call. Both client and server can send messages at any time without the overhead of a new HTTP request. This translates directly to lower latency, fewer round-trips, and more efficient resource usage for applications like chat, live collaboration, real-time dashboards, or game state synchronization.

The tradeoff is complexity: bidirectional streams are stateful and require careful lifecycle management (when to half-close, how to handle reconnects). REST's statelessness makes it easier to scale horizontally and reason about failure scenarios. For use cases where real-time is a hard requirement and the clients are trusted internal services, gRPC streaming is the superior choice. For external-facing APIs or occasional communication, REST's simplicity is still preferable.

---

### 10. Schema-based Protocol Buffers vs schema-less JSON in REST API payloads

**Protocol Buffers (schema-based)**:
- Strong typing catches mismatches at compile time via generated code, not at runtime.
- Binary encoding is significantly more compact than JSON (roughly 3–10x smaller for typical payloads) and faster to serialize/deserialize.
- Field numbering enables backward-compatible schema evolution: adding new fields does not break old clients.
- Requires tooling (`protoc`, code generators) and a shared schema repository, adding workflow overhead.
- Not human-readable, making debugging without dedicated tools (like `grpcurl`) harder.

**JSON (schema-less or schema-optional)**:
- Human-readable and inspectable with any text editor or browser devtools — dramatically lowers the barrier to debugging.
- No required compilation step; any language with a JSON library can consume a REST API immediately.
- Schema enforcement is optional (via JSON Schema, OpenAPI, etc.) but not guaranteed end-to-end, creating opportunities for type mismatches at runtime.
- Verbose: field names are repeated in every message, and numeric types are often represented as strings to avoid JavaScript precision issues.
- Easier for third-party developers to integrate with, making JSON/REST the standard for public APIs.

**Conclusion**: Protocol Buffers are the right default for performance-sensitive internal microservice communication where both sides are under your control and deploy together. JSON is the right default for public-facing APIs, browser clients, and integrations with third parties who should not need to install your `.proto` files to call your service.
