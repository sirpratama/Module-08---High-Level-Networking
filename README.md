# Module 8 - High level networking: Rust gRPC

## Reflections

### 1. Key differences between unary, server streaming, and bi-directional streaming RPC, and suitable scenarios

Unary is the simplest form: one request, one response, essentially a function call over the network. It fits operations that are inherently atomic and have a bounded result, like user authentication, fetching a single record, or submitting a payment.

Server streaming starts from a single client request, after which the server pushes a sequence of responses over time. This works well when the result set is large or arrives incrementally: pulling transaction history, downloading a file in chunks, receiving real-time stock price updates, or tailing log lines from a running process. The client asks once and reads until the stream closes.

Bidirectional streaming opens a persistent, full-duplex channel where both client and server send messages independently. Chat apps, collaborative editors, live dashboards where the client sends query refinements while the server pushes new data, or multiplayer game sessions where player inputs and game state flow in both directions simultaneously.

The deciding factor is the shape of the conversation: one-to-one is unary, one-to-many from the server is server streaming, and many-to-many is bidirectional.

---

### 2. Security considerations in a Rust gRPC service regarding authentication, authorization, and data encryption

Data encryption is the baseline. gRPC runs over HTTP/2, which defaults to plaintext in development. Production deployments need TLS. Tonic supports this via rustls or openssl, and every channel should use HTTPS with a valid certificate. Mutual TLS is worth considering for service-to-service traffic where both sides need to prove their identity at the transport layer.

Authentication at the application layer typically goes through interceptors. The standard pattern is attaching a JWT or API key in gRPC metadata, validating it in a server-side interceptor before the handler runs, and rejecting unauthenticated requests with `Status::unauthenticated`. In tonic, this is wired up using tower middleware layers.

Authorization goes a step further. Even authenticated callers should only reach what they are permitted to. Role-based or attribute-based access control should be enforced per RPC method, either in the service implementation or through a dedicated interceptor that checks the caller's permissions against the requested method.

Other things worth keeping in mind: input validation on all protobuf message fields at service boundaries (protobuf does not enforce constraints beyond types), rate limiting to prevent abuse via tower's rate-limit layer, and keeping dependencies up to date to avoid known CVEs in tonic, hyper, and h2.

---

### 3. Potential challenges with bidirectional streaming in Rust gRPC, especially in chat applications

**Backpressure and channel buffer sizing.** The MPSC channel buffer (set to 10 in this tutorial) controls how many in-flight messages the server can queue. If the client consumes messages slower than the server produces them, the channel fills up and `tx.send()` blocks or returns an error. Picking the right size requires knowing your expected traffic patterns.

**Error propagation across stream boundaries.** When a client disconnects mid-stream, `stream.message().await` returns `None` or an error. The server needs to handle this cleanly. The `unwrap_or_else(|_| None)` pattern in the tutorial silently absorbs errors, which is fine for demos, but in production you would want to log and explicitly clean up resources.

**Half-close semantics.** In gRPC, either side can stop sending without closing the receiving direction. Making sure the server finishes delivering replies even after the client stops sending adds complexity that is easy to get wrong.

**Ownership in async tasks.** Rust's ownership rules require data passed into `tokio::spawn` to be `'static`. This forces clones or `Arc`-wrapped state, adding overhead. In a real chat service with user sessions and concurrent async tasks, you end up reaching for `Arc<Mutex<T>>` or message-passing patterns.

**Resource leaks.** Each bidirectional stream spawns a task. Without proper cancellation or cleanup, long-running services accumulate tasks and eventually run out of resources.

---

### 4. Advantages and disadvantages of `tokio_stream::wrappers::ReceiverStream` for streaming responses

**Advantages.** It cleanly bridges Tokio's MPSC `Receiver` to the `Stream` trait that tonic expects, with minimal boilerplate. The producer side uses familiar async channel semantics, making the code easy to follow. It pairs well with `tokio::spawn` to decouple production and consumption, letting the server start responding before it finishes generating data. The bounded channel also provides implicit backpressure: the producer blocks when the buffer fills, preventing unbounded memory growth.

**Disadvantages.** It introduces extra allocation and synchronization overhead compared to implementing `Stream` directly. The buffer size needs manual tuning; too small causes unnecessary blocking, too large wastes memory and delays backpressure signals. `ReceiverStream` has no way to signal cancellation back to the producer: if the client disconnects, the spawned task keeps filling the channel until it is dropped or a send fails. And since each message is heap-allocated and moved through the channel, there is added latency for high-throughput, low-latency use cases.

---

### 5. Ways to structure Rust gRPC code for reuse and modularity

**Separate service implementations into their own modules or files.** Each service (payment, transaction, chat) should live in its own module like `src/services/payment.rs` rather than being bundled into one file. This makes each service independently testable and easier to navigate.

**Pull shared infrastructure into a common location.** Connection setup, interceptor chains, and error-handling helpers belong in something like `src/common.rs` rather than being duplicated across service files.

**Use traits to separate business logic from transport.** The gRPC service trait is the interface, but the actual payment logic (database calls, validation) should live behind a separate application-layer trait. This makes unit testing possible without spinning up a gRPC server.

**Centralize proto-generated code.** The `pub mod services { tonic::include_proto!("services"); }` block appears in both `grpc_server.rs` and `grpc_client.rs`. It belongs in a shared library crate or `src/lib.rs` that both binaries depend on.

**Pass dependencies through a constructor.** Services like `MyPaymentService` should receive their dependencies (database connections, config) via constructor rather than reaching for globals, making them easy to test and configure independently.

---

### 6. Additional steps for more complex payment processing in `MyPaymentService`

The current implementation returns `success: true` for any request regardless of input. A real payment service needs considerably more.

**Idempotency key handling.** Clients must be able to safely retry failed requests without accidentally charging twice. The server should accept a unique idempotency key per payment and check a persistent store before processing to catch duplicates.

**Database persistence.** Each payment needs to be recorded in a transactional database. The service needs a connection pool (sqlx is the standard in the Rust ecosystem) and must handle transaction rollbacks on failure.

**Payment gateway integration.** The actual charge goes through an external API like Stripe or Midtrans. This brings in async HTTP calls, partial failure scenarios, and webhook callbacks.

**Input validation.** Fields like `user_id` and `amount` need sanity checks. Negative amounts, empty user IDs, and suspiciously large values should be rejected with `Status::invalid_argument`.

**Audit logging.** Every payment attempt, success, and failure needs enough detail for later dispute resolution and compliance requirements.

**Rate limiting and fraud detection.** A single user should not be able to fire hundreds of payment requests per second.

**Error mapping.** Gateway errors, database errors, and validation errors each map to different gRPC status codes (`INTERNAL`, `INVALID_ARGUMENT`, `RESOURCE_EXHAUSTED`, and so on).

---

### 7. Impact of gRPC adoption on distributed system architecture and interoperability

gRPC pushes teams toward contract-first design through Protocol Buffers. Teams have to agree on the `.proto` schema before writing code, which builds better API discipline but adds a design step upfront. The schema also becomes the authoritative documentation.

Code generation from the same `.proto` file across multiple languages (Rust, Go, Python, Java, etc.) is where gRPC pays off architecturally. It removes hand-written serialization code and ensures all services agree on the wire format, reducing integration bugs at service boundaries.

Connection multiplexing via HTTP/2 means a single TCP connection carries many concurrent RPC streams, which cuts the per-connection overhead common in REST over HTTP/1.1 within high-volume microservice meshes.

Interoperability with non-gRPC clients is the main friction point. Browsers cannot call gRPC services directly, so you need grpc-web or a REST transcoding gateway like grpc-gateway or tonic's grpc-web feature to bridge the gap. This makes gRPC a better fit for internal service-to-service communication than for public-facing APIs.

Schema evolution requires discipline. Adding fields is backward-compatible because older clients simply ignore new ones, but removing or renumbering fields is a breaking change. Multi-team environments need versioned APIs and coordinated rollouts to handle this safely.

---

### 8. HTTP/2 (gRPC) vs HTTP/1.1 vs HTTP/1.1 with WebSocket for REST APIs

**HTTP/2** allows many concurrent requests to share a single connection without HTTP-layer head-of-line blocking. HPACK header compression reduces overhead for chatty APIs, and binary framing is more efficient to parse than HTTP/1.1's text format. On the downside, it is harder to debug without tooling, head-of-line blocking still occurs at the TCP layer (QUIC and HTTP/3 address this), and TLS is practically required in real deployments, adding handshake overhead.

**HTTP/1.1** is universally supported and easy to debug with curl or browser devtools with no special client library needed. Caching semantics and load balancer support are well-understood. The downsides are one request per connection (or pipelining with its limitations), verbose text headers repeated on every request, and no native streaming.

**HTTP/1.1 with WebSocket** provides full-duplex real-time communication with broad browser support and a relatively simple protocol upgrade that works through most proxies. The tradeoffs are significant though: no built-in schema or typing, no standard request-response correlation, stateful connections that are complex to load balance, and incompatibility with standard HTTP middleware like caching and auth headers.

In short, gRPC over HTTP/2 wins on performance and type safety for internal microservices. HTTP/1.1 REST wins on simplicity and compatibility for external APIs. WebSocket fills the gap for browser-based real-time features where gRPC cannot reach.

---

### 9. REST request-response model vs gRPC bidirectional streaming for real-time communication

REST is request-driven: the client has to initiate every exchange. Real-time behavior requires either polling (repeated HTTP requests at intervals) or long-polling (holding a connection open until an event fires). Both waste resources and introduce latency.

Server-Sent Events improve the server-to-client direction but are still one-way and layered on top of HTTP/1.1 semantics.

gRPC bidirectional streaming opens a persistent, full-duplex channel from the first call. Both sides can send messages at any time without the overhead of a new HTTP request, which means lower latency, fewer round-trips, and more efficient resource use for chat, live collaboration, real-time dashboards, or game state synchronization.

The tradeoff is complexity. Bidirectional streams are stateful and need careful lifecycle management around when to half-close and how to handle reconnects. REST's statelessness makes it easier to scale horizontally and reason about failures. For internal services where real-time is a hard requirement, gRPC streaming is the better fit. For external-facing APIs or occasional communication, REST's simplicity still wins.

---

### 10. Schema-based Protocol Buffers vs schema-less JSON in REST API payloads

**Protocol Buffers** catch type mismatches at compile time through generated code, not at runtime. Binary encoding is significantly more compact than JSON (roughly 3 to 10 times smaller for typical payloads) and faster to serialize and deserialize. Field numbering allows backward-compatible schema evolution since adding new fields does not break older clients. The tradeoffs are tooling overhead (protoc, code generators, a shared schema repository) and the fact that the binary format is not human-readable without dedicated tools like grpcurl.

**JSON** is human-readable and inspectable with any text editor or browser devtools, which considerably lowers the barrier to debugging. No compilation step is needed; any language with a JSON library can consume a REST API immediately. Schema enforcement is optional via JSON Schema or OpenAPI, but it is not guaranteed end-to-end, leaving room for type mismatches at runtime. JSON is also verbose: field names repeat in every message, and numeric types often appear as strings to sidestep JavaScript precision issues. It is much easier for third parties to integrate with, which is why JSON/REST remains the standard for public APIs.

Protocol Buffers make sense for performance-sensitive internal microservice communication where both sides are under your control and deploy together. JSON makes sense for public-facing APIs, browser clients, and third-party integrations where you cannot expect callers to install your `.proto` files.
