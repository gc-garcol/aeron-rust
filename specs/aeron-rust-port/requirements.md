# Requirements Document

## Introduction

This document describes the requirements for porting Aeron (https://github.com/aeron-io/aeron) to Rust, covering three components: Aeron Transport (Media Driver + client library), Aeron Archive and Aeron Cluster. The primary goal is interoperability at the wire protocol and file format level with the upstream Java/C implementation, so that Rust and Java/C clients/drivers can exchange data with each other.

The scope is very large, so implementation is divided into three sequential phases:

- **Phase 1 – Transport**: shared-memory primitives, wire protocol, Media Driver, client library.
- **Phase 2 – Archive**: recording, replay, catalog, archive control protocol, replication, AeronArchive client.
- **Phase 3 – Cluster**: Consensus Module (Raft), election, log replication, snapshot, Clustered Service Container, AeronCluster client.

The project is a Cargo workspace consisting of multiple crates. The upstream version used as the reference standard (Reference_Version) is pinned to a specific Aeron release tag and recorded in the repository.

## Glossary

- **Workspace**: The root Cargo workspace at the repository directory, containing all crates of the project.
- **Reference_Version**: The release tag of upstream Aeron (Java/C) chosen as the reference standard for the wire protocol, file formats and SBE schemas.
- **Upstream_Implementation**: The Aeron Java or C implementation at Reference_Version.
- **Agrona_Crate**: The Rust crate containing shared primitives: atomic buffer, ring buffer, broadcast buffer, counters, idle strategy, agent runner.
- **Atomic_Buffer**: A memory region (heap or memory-mapped) supporting ordered access (plain, volatile/acquire-release, ordered, CAS, get-and-add) using a little-endian layout.
- **Many_To_One_Ring_Buffer**: A multi-producer, single-consumer ring buffer with a layout compatible with Agrona `ManyToOneRingBuffer`.
- **One_To_One_Ring_Buffer**: A single-producer, single-consumer ring buffer with a layout compatible with Agrona `OneToOneRingBuffer`.
- **Broadcast_Buffer**: A single-transmitter, multi-receiver buffer with a layout compatible with Agrona `BroadcastTransmitter`/`BroadcastReceiver`.
- **Counters_Manager**: The component that allocates and manages counters in the metadata and value regions of the CnC_File.
- **Counter**: A 64-bit value with associated metadata (type id, key, label) in the counters region.
- **CnC_File**: The memory-mapped Command-and-Control file (`cnc.dat`), containing the to-driver ring buffer, to-clients broadcast buffer, counters metadata/values and error log.
- **Log_Buffer**: A memory-mapped file consisting of 3 Term_Buffers and a Log_Metadata region, used for one Publication or Image.
- **Term_Buffer**: A partition of a Log_Buffer containing consecutive frames, with a size that is a power of 2 in the range 64 KiB to 1 GiB.
- **Log_Metadata**: The metadata region in a Log_Buffer containing tail counters, active term count, default frame header, MTU, term length, page size, correlation id and status flags.
- **Frame**: A unit of data with a header according to the Aeron wire protocol.
- **Frame_Codec**: The component that encodes/decodes frame headers: Data (DATA/PAD), Setup (SETUP), Status Message (SM), NAK, RTTM, Error (ERR), Response Setup (RSP_SETUP) and Resolution (RES).
- **Frame_Printer**: The component that formats a decoded frame into human-readable text and into bytes in wire format.
- **Media_Driver**: The Rust process (or embedded library) that manages network and shared memory resources, consisting of the Driver_Conductor, Sender and Receiver.
- **Driver_Conductor**: The agent in the Media_Driver that processes commands from clients and manages the lifecycle of Publications, Subscriptions, Images and resources.
- **Sender**: The agent in the Media_Driver that sends data from Network_Publications to sockets and handles Status Messages, NAKs and retransmits.
- **Receiver**: The agent in the Media_Driver that receives frames from sockets, writes them into the Image's Log_Buffer, and sends Status Messages and NAKs.
- **Threading_Mode**: The threading configuration of the Media_Driver: DEDICATED, SHARED_NETWORK, SHARED, INVOKER.
- **Channel_URI**: A channel configuration string in the format `aeron:udp?...` or `aeron:ipc?...` (and the `aeron-spy:` prefix).
- **Channel_URI_Parser**: The component that parses a Channel_URI string into a ChannelUri structure.
- **Channel_URI_Printer**: The component that formats a ChannelUri structure into a Channel_URI string.
- **Network_Publication**: A driver-side Publication sending over UDP (unicast, multicast or multi-destination-cast).
- **IPC_Publication**: A driver-side Publication that shares a Log_Buffer via shared memory, without going through a socket.
- **Client**: The Rust client library (equivalent to `Aeron` in Java) that communicates with the Media_Driver via the CnC_File.
- **Client_Conductor**: The component in the Client that sends commands to the driver and receives responses from the to-clients broadcast buffer.
- **Publication**: A client-side handle allowing multiple threads to concurrently write messages to a stream (concurrent publication).
- **Exclusive_Publication**: A client-side handle allowing a single thread to write messages to a stream, supporting `try_claim`, `offer` and `append_padding`.
- **Subscription**: A client-side handle for receiving messages from one or more Images of the same channel and stream id.
- **Image**: The receiving-side replica of a stream from a specific publisher (identified by session id).
- **Fragment_Assembler**: The component that reassembles fragments (BEGIN/END flags) into complete messages.
- **Flow_Control**: The strategy at the Sender that limits the send position based on Status Messages: unicast, max multicast, min multicast, tagged.
- **Congestion_Control**: The strategy at the Receiver that determines the receiver window: static window and CUBIC.
- **Loss_Detector**: The component at the Receiver that detects gaps in a Term_Buffer and triggers NAKs.
- **Retransmit_Handler**: The component at the Sender that handles NAKs and schedules retransmits.
- **Position**: The 64-bit byte position in a stream, computed from the initial term id, term id, term offset and term length.
- **Error_Log**: The distinct error log in the CnC_File, with a layout compatible with Agrona `DistinctErrorLog`.
- **SBE_Codec**: Encode/decode code generated from the SBE schema XML files of the Upstream_Implementation.
- **Archive**: The Rust service that records streams to files and replays them, equivalent to Aeron Archive.
- **Archive_Conductor**: The agent in the Archive that processes control requests and coordinates recording, replay and replication.
- **Recording**: A continuous on-disk record of a stream, identified by a recording id.
- **Segment_File**: A file containing Recording data, named in the format `<recordingId>-<segmentBasePosition>.rec`.
- **Catalog**: The `archive.catalog` file containing descriptors of all Recordings, with a layout compatible with the Upstream_Implementation.
- **Recording_Descriptor**: The metadata record of a Recording in the Catalog: start/stop position, timestamps, stream id, channel, source identity, term/segment/MTU length.
- **Archive_Control_Protocol**: The SBE request/response protocol over Aeron between a client and the Archive.
- **Replay**: Playback of a section of a Recording as a new Publication to a client.
- **Replication**: Copying a Recording from a source Archive to a destination Archive, optionally continuing with the live stream.
- **Archive_Client**: The Rust client library equivalent to `AeronArchive`.
- **Consensus_Module**: The Rust component implementing Raft-style consensus for Aeron Cluster.
- **Cluster_Member**: A node in the cluster, running a Consensus_Module, an Archive and a Clustered_Service_Container.
- **Election**: The leader election process of the Consensus_Module, following a state machine equivalent to upstream.
- **Leadership_Term**: A leader's term, identified by a monotonically increasing leadership term id.
- **Cluster_Log**: The log stream written by the leader and replicated to followers over Aeron, recorded by the Archive.
- **Commit_Position**: The Cluster_Log position acknowledged by a majority (quorum) of Cluster_Members.
- **Snapshot**: The state of the Consensus_Module and the Clustered_Services at a log position, stored as a Recording.
- **Recording_Log**: The `recording.log` file recording the history of Leadership_Terms and Snapshots, with a layout compatible with the Upstream_Implementation.
- **Clustered_Service**: A user-implemented trait containing deterministic business logic running on the cluster.
- **Clustered_Service_Container**: The component hosting Clustered_Services, reading the Cluster_Log and invoking callbacks.
- **Cluster_Client**: The Rust client library equivalent to `AeronCluster`, sending messages via Ingress and receiving via Egress.
- **Ingress**: The channel from a Cluster_Client to the Consensus_Module.
- **Egress**: The channel from the cluster to a Cluster_Client.
- **Cluster_Session**: The connection session of a Cluster_Client with the cluster.
- **Interop_Test_Suite**: The automated test suite that runs Rust components together with the Upstream_Implementation to verify interoperability.
- **CI_Pipeline**: The continuous integration pipeline that runs build, lint and tests for the Workspace.

## Requirements

### Requirement 1: Cargo Workspace Structure and Phasing

**User Story:** As a developer, I want the project organized as a multi-crate Cargo workspace by phase, so that each component can be developed, tested and released independently.

#### Acceptance Criteria

1. THE Workspace SHALL contain separate crates for: shared primitives (Agrona_Crate), wire protocol and Frame_Codec, Client, Media_Driver, SBE_Codec, Archive, Archive_Client, Consensus_Module together with Clustered_Service_Container, and Cluster_Client.
2. THE Workspace SHALL record the Reference_Version in a configuration file at the repository root.
3. THE Workspace SHALL build successfully with the command `cargo build --workspace` on Linux x86_64, Linux aarch64 and macOS aarch64 using the Rust stable toolchain pinned in the `rust-toolchain.toml` file.
4. THE CI_Pipeline SHALL run `cargo fmt --check`, `cargo clippy --workspace -- -D warnings` and `cargo test --workspace` for every commit.
5. THE Workspace SHALL complete Phase 1 (Transport) before starting Phase 2 (Archive), and complete Phase 2 before starting Phase 3 (Cluster), where a phase is considered complete when all acceptance criteria of that phase are met and the Interop_Test_Suite of that phase passes.
6. THE Workspace SHALL mark every `unsafe` block with a `// SAFETY:` comment describing the invariant that guarantees correctness.

### Requirement 2: Atomic Buffer and Ordered Memory Access

**User Story:** As a developer building the driver, I want a safe Atomic_Buffer over memory-mapped regions, so that all shared memory structures can be accessed concurrently across processes.

#### Acceptance Criteria

1. THE Atomic_Buffer SHALL provide plain get/put, get-volatile (acquire), put-ordered (release), compare-and-set and get-and-add operations for i32 and i64 types at aligned offsets.
2. THE Atomic_Buffer SHALL store all multi-byte values in little-endian byte order.
3. IF an access operation goes beyond the capacity of the Atomic_Buffer, THEN THE Atomic_Buffer SHALL return a bounds-check error in builds with bounds checking enabled.
4. IF an atomic operation is invoked at an offset not aligned to the size of the data type, THEN THE Atomic_Buffer SHALL return an alignment error.
5. FOR ALL values v and valid offsets o, putting value v at o and then getting at o SHALL return v (round-trip).

### Requirement 3: Ring Buffer and Broadcast Buffer

**User Story:** As a developer, I want ring buffers and broadcast buffers with layouts compatible with Agrona, so that the Rust Client and Media_Driver can communicate with the Upstream_Implementation via the CnC_File.

#### Acceptance Criteria

1. THE Many_To_One_Ring_Buffer SHALL use the record layout (length, type, payload, 8-byte alignment) and trailer (tail, head cache, head, correlation counter, consumer heartbeat) identical to Agrona `ManyToOneRingBuffer` at Reference_Version.
2. WHEN multiple producers write concurrently to the Many_To_One_Ring_Buffer, THE Many_To_One_Ring_Buffer SHALL deliver to the consumer every successfully written message, each exactly once and preserving the write order of each producer.
3. IF a message exceeds the max message length of the ring buffer, THEN THE Many_To_One_Ring_Buffer SHALL reject the write and return an error.
4. WHILE the ring buffer does not have enough capacity for the message, THE Many_To_One_Ring_Buffer SHALL return `false` for the write operation.
5. THE One_To_One_Ring_Buffer SHALL use a layout compatible with Agrona `OneToOneRingBuffer` at Reference_Version.
6. THE Broadcast_Buffer SHALL use a record and trailer layout compatible with the Agrona broadcast buffer at Reference_Version.
7. WHEN a receiver of the Broadcast_Buffer is overwritten (lapped) by the transmitter, THE Broadcast_Buffer SHALL report the lapped state to the receiver and increment the lapped count.
8. FOR ALL valid message sequences written to the One_To_One_Ring_Buffer, the message sequence read by the consumer SHALL equal the written message sequence (round-trip, order preserved).

### Requirement 4: Counters and Error Log

**User Story:** As an operator, I want the counters and error log in the CnC_File to be compatible with upstream tools, so that the Java `AeronStat` and `ErrorStat` can be used to monitor the Rust driver.

#### Acceptance Criteria

1. THE Counters_Manager SHALL use the metadata record layout (state, type id, free-for-reuse deadline, 112-byte key, 380-byte label) and 128-byte value record identical to Agrona `CountersManager` at Reference_Version.
2. WHEN a Counter is allocated, THE Counters_Manager SHALL write the metadata with state ALLOCATED and return the counter id.
3. WHEN a Counter is freed, THE Counters_Manager SHALL set the state to RECLAIMED and reuse the counter id only after the free-for-reuse timeout has elapsed.
4. IF the counters region has no free slots, THEN THE Counters_Manager SHALL return an out-of-capacity error.
5. THE Media_Driver SHALL allocate system counters with type ids and labels identical to the Upstream_Implementation at Reference_Version.
6. WHEN an error occurs in an agent of the Media_Driver, THE Error_Log SHALL record the error using the Agrona distinct error log layout, incrementing the observation count if the error already exists.
7. WHEN the Upstream_Implementation's `AeronStat` reads a CnC_File created by the Media_Driver, THE Media_Driver SHALL display all counters with correct labels and values (verified by the Interop_Test_Suite).

### Requirement 5: Wire Protocol and Frame Codec

**User Story:** As a developer, I want to accurately encode/decode every frame of the Aeron wire protocol, so that the Rust Media_Driver can exchange UDP packets with the Upstream_Implementation.

#### Acceptance Criteria

1. THE Frame_Codec SHALL encode and decode the DATA, PAD, SETUP, SM, NAK, RTTM, ERR, RSP_SETUP and RES frame headers with byte layout, frame type, version and flags identical to the Upstream_Implementation at Reference_Version.
2. THE Frame_Codec SHALL store all header fields in little-endian byte order and align frames to 32 bytes (FRAME_ALIGNMENT).
3. IF a received datagram has a length smaller than the header length of the corresponding frame type, THEN THE Frame_Codec SHALL return a malformed frame error.
4. IF a frame has a version different from the supported protocol version, THEN THE Frame_Codec SHALL return an unsupported version error.
5. IF a frame has an unknown frame type, THEN THE Frame_Codec SHALL return an unknown frame type error.
6. THE Frame_Printer SHALL format every decoded frame into bytes in wire format and into a text string describing each header field.
7. FOR ALL valid frame headers h, encoding h into bytes and then decoding SHALL produce a header equal to h (round-trip).
8. FOR ALL valid frame bytes b, decoding b and then encoding SHALL produce a byte sequence equal to b (round-trip).
9. WHEN the Interop_Test_Suite supplies frames captured from the Upstream_Implementation, THE Frame_Codec SHALL decode each frame into a value matching the value recorded in the test fixture.

### Requirement 6: Channel URI

**User Story:** As a client user, I want to configure channels using Channel_URIs with the same syntax as upstream, so that existing configurations can be reused with the Rust implementation.

#### Acceptance Criteria

1. WHEN a valid Channel_URI string with media `udp` or `ipc` is provided, THE Channel_URI_Parser SHALL parse it into a ChannelUri consisting of a prefix, media and a set of key-value parameters.
2. THE Channel_URI_Parser SHALL support the parameters present in the Upstream_Implementation at Reference_Version, including at minimum: `endpoint`, `interface`, `control`, `control-mode`, `ttl`, `mtu`, `term-length`, `init-term-id`, `term-id`, `term-offset`, `session-id`, `linger`, `reliable`, `tags`, `alias`, `sparse`, `eos`, `tether`, `group`, `rejoin`, `fc`, `cc`, `so-sndbuf`, `so-rcvbuf`, `rcv-wnd`.
3. IF a Channel_URI string has invalid syntax or an unsupported media, THEN THE Channel_URI_Parser SHALL return an error describing the position and cause of the error.
4. THE Channel_URI_Printer SHALL format a ChannelUri into a valid Channel_URI string.
5. FOR ALL valid ChannelUri u, printing u and then parsing SHALL produce a ChannelUri equivalent to u (round-trip).

### Requirement 7: Log Buffer and Term Buffer

**User Story:** As a developer, I want the Log_Buffer to have a file format compatible with upstream, so that the Rust Client can publish/subscribe on Log_Buffers created by the upstream Media_Driver and vice versa.

#### Acceptance Criteria

1. THE Log_Buffer SHALL have a layout consisting of 3 consecutive Term_Buffers and a Log_Metadata region with field positions and sizes identical to the Upstream_Implementation at Reference_Version.
2. IF the term length is not a power of 2 or is outside the range 64 KiB to 1 GiB, THEN THE Media_Driver SHALL refuse to create the Log_Buffer and return an error to the Client.
3. WHEN a message with a length greater than the max payload length (MTU minus header length) is written, THE Exclusive_Publication SHALL split the message into multiple fragments with the BEGIN flag on the first fragment and the END flag on the last fragment.
4. WHEN the tail of the current Term_Buffer exceeds the term length, THE Publication SHALL write a PAD frame into the remaining space and rotate to the next Term_Buffer by updating the active term count.
5. THE Publication SHALL compute Position using the formula `(termId - initialTermId) * termLength + termOffset`, identical to the Upstream_Implementation.
6. FOR ALL message sequences written to a Log_Buffer by an Exclusive_Publication, reading the Log_Buffer via an Image with a Fragment_Assembler SHALL return a message sequence equal to the written sequence (round-trip).
7. FOR ALL valid (termId, termOffset) pairs, computing the Position and then computing back the termId and termOffset SHALL return the original pair (round-trip).

### Requirement 8: CnC File and Driver–Client Protocol

**User Story:** As a user, I want the Rust Client to connect to either the Rust Media_Driver or the upstream (Java/C) Media_Driver, so that I can choose the driver appropriate for the deployment environment.

#### Acceptance Criteria

1. THE Media_Driver SHALL create the CnC_File in the `aeron.dir` directory with a header (CnC version, region lengths, client liveness timeout, start timestamp, PID) compatible with the Upstream_Implementation at Reference_Version.
2. THE Client SHALL send commands to the driver (add/remove publication, add/remove subscription, add/remove counter, add/remove destination, client keepalive, client close, terminate driver) with message type ids and SBE-less flyweight layouts identical to the Upstream_Implementation.
3. THE Driver_Conductor SHALL send responses (on error, on available image, on publication ready, on operation success, on unavailable image, on exclusive publication ready, on subscription ready, on counter ready, on unavailable counter, on client timeout) with message type ids and layouts identical to the Upstream_Implementation.
4. IF the CnC version in the CnC_File is not compatible with the major version supported by the Client, THEN THE Client SHALL return a version mismatch error on connect.
5. IF the Media_Driver does not update the consumer heartbeat within the driver timeout (default 10 seconds), THEN THE Client SHALL report a driver timeout error via the error handler and close its resources.
6. IF a Client does not send a keepalive within the client liveness timeout (default 10 seconds), THEN THE Driver_Conductor SHALL release all resources of that Client and send on client timeout.
7. WHEN the Media_Driver starts and detects a CnC_File of an active driver in the same directory, THE Media_Driver SHALL refuse to start and report an active driver error.
8. WHEN the Interop_Test_Suite runs the Rust Client with the Java or C Media_Driver, THE Client SHALL successfully publish and subscribe over IPC and UDP unicast.

### Requirement 9: Media Driver – Conductor and Threading

**User Story:** As an operator, I want the Rust Media_Driver to support configurable threading modes and parameters identical to upstream, so that performance can be tuned for each environment.

#### Acceptance Criteria

1. THE Media_Driver SHALL support the Threading_Modes DEDICATED, SHARED_NETWORK, SHARED and INVOKER.
2. THE Media_Driver SHALL read configuration from environment variables and system-property-style keys with the same names as the Upstream_Implementation (for example `aeron.dir`, `aeron.threading.mode`, `aeron.term.buffer.length`, `aeron.mtu.length`).
3. WHEN a Client sends an add publication command with a valid Channel_URI, THE Driver_Conductor SHALL create or reuse a Network_Publication or IPC_Publication and send a publication ready response including the Log_Buffer path.
4. WHEN a Client sends an add subscription command with a valid Channel_URI, THE Driver_Conductor SHALL create the subscription and send a subscription ready response.
5. IF a command from a Client contains an invalid Channel_URI or parameters conflicting with existing resources, THEN THE Driver_Conductor SHALL send an on error response including an error code and a descriptive message.
6. WHEN the reference count of a Publication reaches 0, THE Driver_Conductor SHALL retain the Log_Buffer for the linger timeout before releasing it.
7. THE Media_Driver SHALL support authenticated termination following the terminate driver mechanism of the Upstream_Implementation when enabled in the configuration.

### Requirement 10: Media Driver – UDP Unicast, Multicast and MDC

**User Story:** As a user, I want to transmit data over UDP unicast, multicast and multi-destination-cast, so that different network topologies are supported.

#### Acceptance Criteria

1. WHEN a Network_Publication with a unicast endpoint is created, THE Sender SHALL send SETUP frames to the endpoint until the first Status Message is received.
2. WHEN the Receiver receives a SETUP frame for a subscription matching the channel and stream id, THE Receiver SHALL create a new Image and the Driver_Conductor SHALL send on available image to the Client.
3. WHERE the channel has an endpoint that is a multicast address, THE Media_Driver SHALL join the multicast group on the configured interface and apply the `ttl`.
4. WHERE the channel has a `control` parameter with `control-mode=dynamic`, THE Sender SHALL send to every receiver registered via Status Messages on the control endpoint.
5. WHERE the channel has `control-mode=manual`, THE Media_Driver SHALL send only to destinations added via the add destination command.
6. WHILE an Image receives no frames within the image liveness timeout, THE Receiver SHALL mark the Image as inactive and the Driver_Conductor SHALL send on unavailable image.
7. WHEN the Interop_Test_Suite runs the Rust Media_Driver and the Java or C Media_Driver at the two ends of a UDP unicast or multicast channel, THE Media_Driver SHALL transmit 1,000,000 messages with content and order fully matching on the receiving side.

### Requirement 11: IPC Publication

**User Story:** As a user, I want to transmit messages between processes on the same machine via shared memory, so that the lowest latency is achieved.

#### Acceptance Criteria

1. WHEN a Client adds a publication with channel `aeron:ipc`, THE Driver_Conductor SHALL create an IPC_Publication with a single Log_Buffer shared by the publisher and subscribers.
2. WHILE an IPC_Publication has subscribers, THE Driver_Conductor SHALL limit the publisher limit to the position of the slowest subscriber plus the term window length.
3. WHERE a subscription has the parameter `tether=false`, THE Driver_Conductor SHALL exclude that subscriber from the publisher limit calculation when the subscriber falls behind beyond the untethered window limit timeout.
4. FOR ALL message sequences published via an IPC_Publication, a Subscription on the same channel and stream id SHALL receive a message sequence equal to the published sequence (round-trip).

### Requirement 12: Flow Control and Congestion Control

**User Story:** As an operator, I want to choose flow control and congestion control strategies identical to upstream, so that the send rate can be controlled according to the number of receivers and network conditions.

#### Acceptance Criteria

1. THE Sender SHALL support the Flow_Control strategies unicast, max multicast, min multicast and tagged, selected via the `fc` parameter of the Channel_URI.
2. WHEN the Sender receives a Status Message, THE Flow_Control SHALL compute the sender limit as the consumption position plus the receiver window according to the selected strategy.
3. WHERE the Flow_Control is min multicast with a group min size parameter, THE Sender SHALL advance the sender limit only when the number of active receivers reaches the group min size.
4. WHILE a receiver does not send a Status Message within the Flow_Control receiver timeout, THE Flow_Control SHALL exclude that receiver from the sender limit calculation.
5. THE Receiver SHALL support the Congestion_Control strategies static window and CUBIC, selected via the `cc` parameter of the Channel_URI.
6. FOR ALL sequences of Status Messages, the sender limit computed by the Flow_Control SHALL be non-decreasing over time for the unicast strategy (monotonic invariant).

### Requirement 13: Loss Detection, NAK and Retransmit

**User Story:** As a user, I want reliable streams when the network drops packets, so that Subscriptions receive all data in order.

#### Acceptance Criteria

1. WHEN the Receiver detects a gap between the rebuild position and the high-water-mark of an Image, THE Loss_Detector SHALL send a NAK containing the term id, term offset and length of the gap after the configured NAK delay.
2. WHEN the Sender receives a NAK for a region still within the Term_Buffer, THE Retransmit_Handler SHALL retransmit that data region after the retransmit delay and ignore duplicate NAKs within the retransmit linger period.
3. IF a NAK references a data region that has been overwritten in the Term_Buffer, THEN THE Retransmit_Handler SHALL ignore that NAK and increment the corresponding counter.
4. WHERE the channel has `reliable=false`, THE Receiver SHALL write PAD into the gap instead of sending a NAK.
5. WHEN the Receiver receives an RTTM request, THE Receiver SHALL respond with an RTTM reply so that the Sender can measure the round-trip time.
6. WHEN the Interop_Test_Suite simulates a 5% packet loss rate on a UDP channel, THE Subscription SHALL receive all published messages in the correct order.

### Requirement 14: Client – Publication and Exclusive Publication

**User Story:** As an application developer, I want a publish API equivalent to upstream with Rust idioms, so that I can send high-performance messages and handle back-pressure explicitly.

#### Acceptance Criteria

1. THE Publication SHALL provide `offer`, `offer` with vectored buffers and `try_claim`, allowing concurrent calls from multiple threads.
2. THE Exclusive_Publication SHALL provide `offer`, `try_claim` and `append_padding`, intended for a single writing thread.
3. WHEN `offer` succeeds, THE Publication SHALL return the new Position after the message.
4. IF the Publication has no connected subscribers, THEN THE Publication SHALL return the result NOT_CONNECTED.
5. IF the Position after writing exceeds the publisher limit, THEN THE Publication SHALL return the result BACK_PRESSURED.
6. IF the Publication is in the process of rotating terms, THEN THE Publication SHALL return the result ADMIN_ACTION.
7. IF the Publication is closed, THEN THE Publication SHALL return the result CLOSED.
8. IF the Position reaches the max possible position of the stream, THEN THE Publication SHALL return the result MAX_POSITION_EXCEEDED.
9. THE Publication SHALL support a reserved value supplier for writing the 64-bit reserved value field in the DATA frame header.
10. THE Client SHALL represent offer results using a Rust enum or Result type instead of negative magic-number values.

### Requirement 15: Client – Subscription, Image and Fragment Assembler

**User Story:** As an application developer, I want to poll messages from a Subscription with a zero-copy API, so that messages are processed with low latency.

#### Acceptance Criteria

1. THE Subscription SHALL provide `poll`, `controlled_poll`, `block_poll` and `raw_poll` with a fragment limit, returning the number of fragments processed.
2. WHEN `poll` is called, THE Subscription SHALL pass fragments to the handler as borrowed slices referencing the Term_Buffer together with the header, without copying data.
3. WHEN the handler of `controlled_poll` returns ABORT, THE Image SHALL keep the subscriber position at the current fragment.
4. WHEN the handler of `controlled_poll` returns BREAK, COMMIT or CONTINUE, THE Image SHALL process according to semantics identical to the Upstream_Implementation.
5. WHEN the Client receives on available image or on unavailable image, THE Subscription SHALL invoke the registered available image handler or unavailable image handler.
6. THE Fragment_Assembler SHALL reassemble fragments from the BEGIN flag to the END flag with the same session id into a complete message before invoking the user's handler.
7. IF the Fragment_Assembler receives a middle fragment without a corresponding BEGIN fragment, THEN THE Fragment_Assembler SHALL discard that fragment and reset the reassembly state of the session.
8. FOR ALL messages with lengths from 0 to the max message length, fragmenting the message by the Publication and then reassembling by the Fragment_Assembler SHALL produce a message equal to the original message (round-trip).

### Requirement 16: SBE Codec

**User Story:** As a developer, I want Rust SBE codecs generated from the upstream schemas, so that the Archive and Cluster are byte-level compatible with the Upstream_Implementation.

#### Acceptance Criteria

1. THE SBE_Codec SHALL be generated from the SBE schema XML files of the Archive (`aeron-archive-codecs.xml`) and the Cluster (`aeron-cluster-codecs.xml`, `aeron-cluster-mark-codecs.xml`) at Reference_Version.
2. THE SBE_Codec SHALL encode the message header (block length, template id, schema id, version) and fields in the exact order, size and endianness defined in the schema.
3. IF a received message has a schema id different from the expected schema id, THEN THE SBE_Codec SHALL return a schema mismatch error.
4. WHEN a message has a version higher than the version supported by the decoder, THE SBE_Codec SHALL decode the known fields and skip the extension according to the block length (forward compatibility).
5. FOR ALL valid SBE messages m, encoding m and then decoding SHALL produce a message equal to m (round-trip).

### Requirement 17: Archive – Recording

**User Story:** As a user, I want to record Aeron streams to disk, so that historical data can be replayed.

#### Acceptance Criteria

1. WHEN the Archive receives a valid StartRecordingRequest, THE Archive_Conductor SHALL create a subscription for the channel and stream id, record each new Image as a Recording and send a START signal to the client.
2. THE Archive SHALL write Recording data into Segment_Files with names and segment sizes compatible with the Upstream_Implementation at Reference_Version.
3. WHEN an Image of a Recording closes, THE Archive SHALL update the stop position and stop timestamp in the Recording_Descriptor and send a STOP signal.
4. WHEN the Archive receives an ExtendRecordingRequest for a stopped Recording, THE Archive SHALL continue recording into that Recording from the stop position if the stream parameters match the Recording_Descriptor.
5. IF a StartRecordingRequest duplicates the channel and stream id of an active recording subscription, THEN THE Archive_Conductor SHALL return a ControlResponse with code ERROR.
6. WHERE the file sync level is configured greater than 0, THE Archive SHALL fsync Segment_Files according to the configured sync level.
7. THE Archive SHALL update the recording position counter, with a type id identical to the Upstream_Implementation, while the Recording is being recorded.

### Requirement 18: Archive – Catalog

**User Story:** As an operator, I want a Catalog compatible with upstream, so that the Java `ArchiveTool` can read and verify archives created by Rust.

#### Acceptance Criteria

1. THE Catalog SHALL use a header and Recording_Descriptor layout (SBE `RecordingDescriptor`) compatible with the Upstream_Implementation at Reference_Version.
2. WHEN the Archive starts with an existing Catalog, THE Archive SHALL load every Recording_Descriptor and continue assigning increasing recording ids from the largest existing value.
3. WHEN the Archive receives a ListRecordingsRequest, ListRecordingsForUriRequest or ListRecordingRequest, THE Archive_Conductor SHALL return the Recording_Descriptors matching the criteria in ascending recording id order.
4. WHEN the Archive receives a PurgeRecordingRequest for a stopped Recording, THE Archive SHALL delete the Segment_Files and mark the Recording_Descriptor with the DELETED state, as the Upstream_Implementation at Reference_Version does (INVALID is reserved for descriptors that fail verification).
5. IF the Catalog has an invalid checksum or header at startup, THEN THE Archive SHALL refuse to start and report a descriptive error.
6. FOR ALL valid Recording_Descriptors d, writing d to the Catalog and then reading it back SHALL produce a descriptor equal to d (round-trip).
7. WHEN the Interop_Test_Suite runs the Upstream_Implementation's `ArchiveTool` on an archive directory created by the Rust Archive, THE Archive SHALL have a Catalog and Segment_Files reported as valid by the `verify` command.

### Requirement 19: Archive – Replay

**User Story:** As a user, I want to replay a section of a Recording, including a Recording still being recorded, so that state can be restored or data reprocessed.

#### Acceptance Criteria

1. WHEN the Archive receives a valid ReplayRequest, THE Archive_Conductor SHALL create an Exclusive_Publication to the replay channel with a session id equal to the low 32 bits of the replay session id and replay data from the start position for the requested length.
2. WHERE the replay length is the null value or the equivalent of `Long.MAX_VALUE`, THE Archive SHALL continue replaying new data while the Recording is still being recorded.
3. WHERE the ReplayRequest has a bounding limit counter, THE Archive SHALL limit the replay position to not exceed the value of that counter.
4. IF the start position is not within the range between the start position and stop position of the Recording or is not frame-aligned, THEN THE Archive_Conductor SHALL return a ControlResponse with code ERROR.
5. WHEN the Archive receives a StopReplayRequest, THE Archive SHALL stop the replay session and close the corresponding Publication.
6. FOR ALL stopped Recordings, replaying the entire Recording SHALL produce a fragment sequence equal to the recorded fragment sequence (round-trip).

### Requirement 20: Archive – Control Protocol and Archive Client

**User Story:** As an application developer, I want a Rust Archive_Client equivalent to `AeronArchive`, so that I can control either the Rust Archive or the upstream Archive.

#### Acceptance Criteria

1. THE Archive_Control_Protocol SHALL use the SBE_Codec for every request, ControlResponse, RecordingDescriptor and RecordingSignalEvent with template ids identical to the Upstream_Implementation.
2. WHEN the Archive_Client connects, THE Archive_Client SHALL send an AuthConnectRequest including the response channel and version, then wait for a ControlResponse OK containing the control session id within the message timeout (default 10 seconds).
3. IF the Archive does not respond within the message timeout, THEN THE Archive_Client SHALL return a timeout error.
4. THE Archive_Client SHALL provide a synchronous API for: start/stop/extend recording, replay, stop replay, list recordings, get recording position, get stop position, truncate recording, purge recording, replicate, stop replication and create/delete segments.
5. THE Archive SHALL support a pluggable authentication mode (authenticator) following the challenge/response flow of the Upstream_Implementation.
6. WHEN the Interop_Test_Suite runs the Rust Archive_Client with the Java Archive, and the Java Archive_Client with the Rust Archive, THE Archive_Client SHALL successfully perform the sequence of record, list, replay and purge operations.

### Requirement 21: Archive – Replication

**User Story:** As an operator, I want to copy Recordings between Archives, so that backups can be created and Cluster catch-up is supported.

#### Acceptance Criteria

1. WHEN the Archive receives a ReplicateRequest, THE Archive_Conductor SHALL connect to the source Archive, replay the source Recording and write it into a new Recording or the specified destination Recording.
2. WHERE the ReplicateRequest has a live destination, THE Archive SHALL switch from replay to the live stream (merge) when the replay position catches up with the live position.
3. WHERE the ReplicateRequest has a stop position, THE Archive SHALL stop replication when the destination Recording reaches that stop position.
4. WHEN replication completes or fails, THE Archive SHALL send the corresponding RecordingSignalEvent (SYNC, REPLICATE_END or STOP) to the client.
5. FOR ALL stopped source Recordings, the destination Recording after replication completes SHALL have byte content equal to the source Recording over the same position range.

### Requirement 22: Cluster – Election and Leadership

**User Story:** As an operator, I want the cluster to automatically elect a leader using Raft, so that the system continues operating when a Cluster_Member fails.

#### Acceptance Criteria

1. THE Consensus_Module SHALL implement the Election with states equivalent to the Upstream_Implementation: INIT, CANVASS, NOMINATE, CANDIDATE_BALLOT, FOLLOWER_BALLOT, LEADER_LOG_REPLICATION, LEADER_REPLAY, LEADER_INIT, LEADER_READY, FOLLOWER_LOG_REPLICATION, FOLLOWER_REPLAY, FOLLOWER_CATCHUP_INIT, FOLLOWER_CATCHUP_AWAIT, FOLLOWER_CATCHUP, FOLLOWER_LOG_INIT, FOLLOWER_LOG_AWAIT, FOLLOWER_READY and CLOSED.
2. THE Consensus_Module SHALL exchange consensus messages (CanvassPosition, RequestVote, Vote, NewLeadershipTerm, AppendPosition, CommitPosition, CatchupPosition, StopCatchup, ...) using the SBE_Codec identical to the Upstream_Implementation.
3. WHEN the leader does not send a heartbeat within the leader heartbeat timeout, THE Consensus_Module of a follower SHALL start a new Election.
4. WHEN a candidate receives votes from a quorum (majority) of Cluster_Members for the same Leadership_Term, THE Consensus_Module SHALL transition the candidate to leader.
5. THE Consensus_Module SHALL ensure that each Leadership_Term has at most one leader (safety invariant).
6. THE Consensus_Module SHALL ensure that the leadership term id increases monotonically across Elections (invariant).
7. WHEN the Interop_Test_Suite stops the leader in a 3-node cluster, THE Consensus_Module SHALL elect a new leader within 3 election timeouts and continue accepting Ingress.

### Requirement 23: Cluster – Log Replication and Commit

**User Story:** As a developer, I want the Cluster_Log to be replicated and committed by quorum, so that every Clustered_Service processes the same sequence of messages in the same order.

#### Acceptance Criteria

1. WHILE a Cluster_Member is the leader, THE Consensus_Module SHALL write sequenced Ingress messages into the Cluster_Log as SessionMessageHeader together with the leader's timestamp.
2. THE Consensus_Module SHALL record the Cluster_Log using the local Archive on each Cluster_Member.
3. WHEN a follower has recorded the Cluster_Log up to a position, THE Consensus_Module of the follower SHALL send AppendPosition to the leader.
4. WHEN a quorum of Cluster_Members has acknowledged a position, THE Consensus_Module of the leader SHALL update the Commit_Position and send CommitPosition to the followers.
5. THE Consensus_Module SHALL ensure that the Commit_Position is non-decreasing (monotonic invariant).
6. WHEN a follower is lagging when joining a Leadership_Term, THE Consensus_Module SHALL catch up the follower via Replication from the leader's Archive and then merge into the live Cluster_Log.
7. FOR ALL Cluster_Members, the sequence of messages received by the Clustered_Service up to the Commit_Position SHALL be identical (consistency invariant).

### Requirement 24: Cluster – Snapshot and Recording Log

**User Story:** As an operator, I want to take snapshots and restore from snapshots, so that cluster restart time is reduced.

#### Acceptance Criteria

1. WHEN the Consensus_Module receives a SNAPSHOT command via the cluster control toggle counter, THE Consensus_Module SHALL write a snapshot of the Consensus_Module state (sessions, timers, pending messages) and request each Clustered_Service to write a Snapshot at the same log position.
2. THE Consensus_Module SHALL store each Snapshot as a Recording in the local Archive and write the corresponding entry into the Recording_Log.
3. THE Recording_Log SHALL use the entry layout (recording id, leadership term id, term base log position, log position, timestamp, service id, type with invalid flag, and archive endpoint for standby snapshots; 64-byte aligned records) compatible with the Upstream_Implementation at Reference_Version.
4. WHEN a Cluster_Member starts, THE Consensus_Module SHALL load the latest valid Snapshot from the Recording_Log and then replay the Cluster_Log from the Snapshot position to the end of the recorded log.
5. FOR ALL Clustered_Service states at position p, restoring from the Snapshot at p and then replaying the log from p SHALL produce a state equal to the state obtained by replaying the entire log from the beginning to the same position (round-trip).
6. FOR ALL valid Recording_Log entries e, writing e and then reading it back SHALL produce an entry equal to e (round-trip).

### Requirement 25: Cluster – Clustered Service Container

**User Story:** As an application developer, I want to implement business logic as a Rust trait, so that the logic runs deterministically on every Cluster_Member.

#### Acceptance Criteria

1. THE Clustered_Service_Container SHALL invoke the Clustered_Service callbacks equivalent to upstream: on start, on session open, on session close, on session message, on timer event, on take snapshot, on role change, on terminate and on new leadership term event.
2. THE Clustered_Service_Container SHALL provide the Clustered_Service with APIs to schedule timers, cancel timers, offer to a Cluster_Session, and obtain cluster time and log position.
3. WHEN the Clustered_Service_Container processes the Cluster_Log, THE Clustered_Service_Container SHALL deliver to the Clustered_Service only messages with positions less than or equal to the Commit_Position.
4. WHEN the Clustered_Service calls offer to a Cluster_Session while the Cluster_Member is not the leader, THE Clustered_Service_Container SHALL discard the Egress message and return a success result to the Clustered_Service to preserve determinism.
5. THE Clustered_Service_Container SHALL support multiple Clustered_Services on one Cluster_Member, each with its own service id.

### Requirement 26: Cluster – Cluster Client, Ingress and Egress

**User Story:** As an application developer, I want a Rust Cluster_Client equivalent to `AeronCluster`, so that I can send requests to the cluster and receive responses.

#### Acceptance Criteria

1. WHEN the Cluster_Client connects, THE Cluster_Client SHALL send a SessionConnectRequest to the Ingress endpoints of the Cluster_Members and wait for a SessionEvent OK containing the cluster session id and leader member id within the message timeout.
2. THE Cluster_Client SHALL provide `offer` and `try_claim` for sending messages to the cluster with a SessionMessageHeader containing the cluster session id and leadership term id.
3. WHEN the Cluster_Client receives a NewLeaderEvent via Egress, THE Cluster_Client SHALL switch the Ingress Publication to the new leader.
4. THE Cluster_Client SHALL send SessionKeepAlive periodically to keep the Cluster_Session active.
5. IF a Cluster_Session receives no keepalive or message within the session timeout, THEN THE Consensus_Module SHALL close the Cluster_Session with reason TIMEOUT and notify the Clustered_Service.
6. IF a SessionConnectRequest is rejected by the authenticator, THEN THE Cluster_Client SHALL return an authentication error including the message from the cluster.
7. WHEN the Interop_Test_Suite runs the Rust Cluster_Client with a Java cluster, and the Java Cluster_Client with a Rust cluster, THE Cluster_Client SHALL complete 10,000 echo request/response pairs with matching content.

### Requirement 27: Performance

**User Story:** As a user, I want the Rust implementation to have performance equivalent to the C implementation, so that it can replace it in low-latency systems.

#### Acceptance Criteria

1. THE Workspace SHALL provide benchmarks equivalent to the `EmbeddedPingPong` and `EmbeddedThroughput` samples of the Upstream_Implementation, run via `cargo bench`.
2. WHEN the IPC ping-pong benchmark with 32-byte messages runs on the same hardware with Threading_Mode DEDICATED and the busy-spin idle strategy, THE Media_Driver SHALL achieve a p99 latency no greater than 120% of the p99 latency of the upstream C Media_Driver.
3. WHEN the IPC throughput benchmark with 32-byte messages runs on the same hardware, THE Media_Driver SHALL achieve a throughput no lower than 80% of the throughput of the upstream C Media_Driver.
4. WHILE the Publication and Subscription are in steady state, THE Client SHALL perform `offer` and `poll` without heap memory allocation.

### Requirement 28: Testing and Interoperability

**User Story:** As a maintainer, I want an automated test suite that verifies correctness and interoperability, so that regressions are detected early.

#### Acceptance Criteria

1. THE Workspace SHALL have property-based tests for every round-trip property stated in this document (codecs, parser/printer, ring buffer, log buffer, catalog, recording log).
2. THE Interop_Test_Suite SHALL download the Upstream_Implementation at Reference_Version and run interop scenarios between Rust components and Java/C components for each phase.
3. THE Workspace SHALL have network fault simulation tests (packet loss, reordering, duplication) for the Media_Driver and node fault tolerance tests (stop, restart, network partition) for the Consensus_Module.
4. WHEN the CI_Pipeline runs on the main branch, THE CI_Pipeline SHALL run the Interop_Test_Suite of every completed phase.
5. IF a test in the Interop_Test_Suite fails, THEN THE CI_Pipeline SHALL mark the build as failed and save the logs of both the Rust process and the upstream process as artifacts.
