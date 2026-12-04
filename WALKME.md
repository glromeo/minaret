This walkthrough follows one request from examples/layer1 end to end: the client sends, the broker routes, the provider replies and the reply comes back.

0. The pieces

- runtime/: the Java client, in three layers:
  - Router: one socket and message frames (Layer 0).
  - ChannelProvider / ChannelClient: channels and topics (Layer 1).
  - proxy / bind: an annotation-driven API (Layer 2).
- broker/: Netty underneath, Micronaut for setup. Each connection gets one Session, and frames are routed without copying the payload.
- javascript/: a port of runtime for Node and the browser.
- monitoring/: a Preact UI that connects as an ordinary client and subscribes to presence events.
- The wire format, M01: M01|to|type|time|ttl|from|replyTo|enc|bodyLength\0body. The header fields are in the order the broker reads them, so it routes from the header alone and never parses the body.

1. Connecting (client)

- examples/layer1/.../EchoProvider.java: Channels.connect(ClientInfo.create("layer1-echo-provider")).
- runtime/.../Channels.java:60 connect:
  - Finds the broker through a named pipe (Windows) or a /tmp Unix socket (elsewhere) for the realm.
  - Builds a Router from a connection factory.
  - Discovery runs inside the factory, so a reconnect can find a broker that restarted on a different port.
- Router.java:201 connect → attemptConnect → connectTo (:255):
  - Detaches the old connection before closing it.
  - Sends client.register with register (:299).
  - Completes only when the broker's client.registered ack arrives.
  - Then re-subscribes any event subscriptions.
  - With a reconnect policy set, it arms a disconnect handler that calls connect again. The exception is close code SUPERSEDED (4001): that clears the policy, so two clients with the same identity don't keep evicting each other.
- Router.java:391 sendMessage: every send goes through here. It stamps from and time, and Wire.prepareBody gzips any body of 1 KB or more.
- Router.java:414 onFrame: incoming frames go onto one single-thread executor. Nothing else in the client guarantees that frames are handled in the order they arrived.
- Router.java:424 dispatch sorts each incoming frame:
  - The registration ack completes the pending register call.
  - event / event.replay frames go to dispatchEvent (:463), which picks handlers by the name in the body.
  - Everything else is parsed into Message<JsonNode> and emitted on handleMessage().

2. Handshake (broker)

- broker/.../routing/WebSocketUpgrade.java:68:
  - Takes over the WebSocket upgrade from Micronaut's HTTP stack and installs its own handlers: idle → WS protocol → aggregator → Session.
  - Turns autoRead back on, which Micronaut had switched off. Without it the handshake completes and nothing is read again.
- Session.java:211 onMessage:
  - Frame.parse (wire/Frame.java:62) reads the header in place over the pooled ByteBuf. It builds no String and copies nothing.
  - The result then goes to dispatch().
- Session.java:239 dispatch():
  - An empty to means the frame is addressed to the broker: it goes to a handle* control-plane handler.
  - Otherwise Policy.resolve applies the TTL and clock offset, and expired frames are dropped.
  - Then the verb picks the lookup table: dispatch/publish/notify read to as a TopicId, any other verb reads it as a RouteId (forwardToRoute, :280).
- Session.java:448 handleRegister:
  - IdentityRegistry.resolveOrClaim gives the same identity the same RouteId every time it connects.
  - If another connection already holds that identity, the older one is closed with SUPERSEDED.
  - It sends the ack, then connections.register, then emits client.connected. Nothing between the ack and the register may hand control back to the event loop (see broker/CLAUDE.md).

3. Channels and topics

- Provider: bus.createChannel("LAYER_1") → ChannelProvider.create → channel.register → broker handleChannelRegister (Session.java:479) → ChannelRegistry.
  - provider.subscribe("echo", …) (ChannelProvider.java:72) sends topic.register. The broker assigns a TopicId.
- Client: bus.connectChannel("LAYER_1") → channel.resolve → broker handleChannelResolve (:505).
  - This is the one asynchronous verb: it waits for a provider to exist.
  - The broker records the provider's RouteId in the session's resolvedChannels.
  - Later traffic from this client goes to that provider, never to a replacement that claims the same name.
- Control round trips on the client go through ChannelBase.request → awaitAck (ChannelBase.java:263):
  - Each request gets a fresh replyTo and an entry in pendingAcks.
  - The handle's one onMessage completes it with a single map lookup.

4. The request: client → provider

- ChannelClient.java:78 dispatch("echo", text):
  - Generates a fresh correlation id (replyTo).
  - destinationFor addresses the topic by TopicId if the handle knows it, otherwise by the path /LAYER_1/echo.
- Broker handleDispatch (Session.java:299):
  - resolveDestination (:404): an id is one UuidTable lookup. A path goes through resolveChannel (:430): the sender's own channel if it is the provider, otherwise its pinned resolvedChannels entry. Then one exact lookup of the topic by name.
  - Direction comes from who sent the frame. Here the sender isn't the provider, so the frame goes to the provider.
  - channels.expectReply(replyTo, sender) claims the correlation id in ReplyTable (ReplyTable.java:27, 64 lock-striped tables). A claim is exclusive, so another client can't hijack a pending reply by reusing an id it has seen.
  - ackResolvedName (:436): if the frame was addressed by path, the broker sends the sender topic.resolved with the TopicId before forwarding the frame.
  - relay → FrameWriter.relay (wire/FrameWriter.java:42) renders the re-stamped header (to=TopicId, new from/time/ttl) and copies the body once into a single buffer, with the WebSocket header filled in afterwards.
  - destination.send → SendRing.enqueue (SendRing.java:73): the destination connection's outbound queue, bounded and dropping the oldest frame when full. A slow consumer only hurts itself.
- Client side, on topic.resolved: ChannelBase.onMessage (:202) caches the name → id mapping, but only if the ack names this handle's channel.

5. The reply: provider → client

- The provider's Router delivers the frame to ChannelBase.onMessage:
  - It looks up handlers by TopicId (to.id). The verb is the same for every topic, so it can't identify one.
  - It sets IN_FLIGHT_REQUEST (a ThreadLocal) to the incoming header and calls the handler.
- In the handler, provider.dispatch("echo", "echo: …") (ChannelProvider.java:101) copies replyTo from IN_FLIGHT_REQUEST. It takes no recipient argument.
- Broker handleDispatch:
  - The sender is the provider, so this is a reply.
  - takeReplyRoute(replyTo) (ChannelRegistry.java:256) removes the correlation entry and returns the waiting client's route.
  - The frame goes only to that client.
- Client:
  - call() would complete through pendingCalls / completeCall (ChannelBase.java:288), which ignores frames that came from itself.
  - The example uses subscribe + dispatch instead, so the reply arrives through the topic handler.

6. The other topic verbs

- publish (Session.java:373):
  - Only the provider may publish.
  - The broker renders the frame once and walks the topic's subscriber list. Each subscriber's queue gets a retainedDuplicate() of the same buffer, so nothing is copied per subscriber.
  - The publisher gets a published ack.
- notify (:336): a message from the provider to one client. replyTo carries the recipient's RouteId. It is a separate verb because reading a missing correlation id as "then it must be a RouteId" would make the broker guess.
- Subscriber lists (ChannelRegistry): each subscription node is in two linked lists, the topic's (walked by fanout) and the subscriber's (walked on disconnect). unlink keeps next so a fanout already walking the list isn't cut short.

7. Events (presence)

- Router.on(name, handler) sends event.subscribe → broker handleEventSubscribe (Session.java:612).
- Events that describe current state (client.connected, channel.registered, topic.registered) are replayed to new subscribers:
  - The snapshot is taken and the subscription added under one ChannelRegistry lock, so nothing can register in between and be missed.
  - The whole snapshot goes out as one event.replay frame, before the ack.
- Live events come from emit (:667).
- EventFilter narrows a subscription by channel/topic, and client.* events by where (matches on client properties).

8. Teardown

- Session.java:722 teardown:
  - Unregisters the connection. If it was replaced by a newer connection with the same identity, it leaves the shared tables alone.
  - Releases the channels it provided, unlinks its subscriptions and cancels any channel.resolve still waiting.
  - Emits channel.removed and then client.disconnected.

9. Layer 2 (annotated)

- ChannelBase.proxy(Class) (:113):
  - Builds a ChannelProxy (a java.lang.reflect.Proxy).
  - TopicCall.plan checks every method when the proxy is built. Each method signature maps to request, send, publish or notify (table in runtime/CLAUDE.md).
- ChannelBase.bind(handlers) (:127) → TopicBinding:
  - Registers each @Topic method through subscribe.
  - A leading UUID parameter receives the sender's RouteId.

Suggested reading order

1. examples/layer1/*
2. runtime/.../Router.java
3. ChannelBase / ChannelClient / ChannelProvider
4. broker/.../routing/Session.java
5. ChannelRegistry, ReplyTable, SendRing
6. wire/Frame and wire/FrameWriter
7. Events / EventRegistry
8. TopicCall / TopicBinding

To check your understanding, read RoutingTest, SessionTest and ChannelBaseTest. Their test names state the rules above.