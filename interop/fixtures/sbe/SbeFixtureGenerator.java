// Encodes sample messages with the upstream (Java, SBE-generated) Aeron 1.53.0 codecs so the
// Rust codecs can be checked byte for byte (Req 16.1, 16.2). Usage: see generate.sh.
import io.aeron.archive.codecs.*;
import io.aeron.cluster.codecs.ClusterMembersExtendedResponseEncoder;
import io.aeron.cluster.codecs.SessionEventEncoder;
import io.aeron.cluster.codecs.EventCode;
import org.agrona.ExpandableArrayBuffer;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;

public class SbeFixtureGenerator
{
    public static void main(final String[] args) throws Exception
    {
        final Path out = Path.of(args[0]);
        Files.createDirectories(out);
        final ExpandableArrayBuffer buffer = new ExpandableArrayBuffer(4096);

        int length = new ControlResponseEncoder()
            .wrapAndApplyHeader(buffer, 0, new io.aeron.archive.codecs.MessageHeaderEncoder())
            .controlSessionId(7)
            .correlationId(42)
            .relevantId(-1)
            .code(ControlResponseCode.ERROR)
            .version(AeronArchiveVersion())
            .errorMessage("no such recording")
            .encodedLength();
        write(out, "control_response", buffer, length + 8);

        length = new RecordingDescriptorEncoder()
            .wrapAndApplyHeader(buffer, 0, new io.aeron.archive.codecs.MessageHeaderEncoder())
            .controlSessionId(1)
            .correlationId(2)
            .recordingId(3)
            .startTimestamp(1_700_000_000_000L)
            .stopTimestamp(1_700_000_001_000L)
            .startPosition(0)
            .stopPosition(65536)
            .initialTermId(5)
            .segmentFileLength(128 * 1024 * 1024)
            .termBufferLength(64 * 1024)
            .mtuLength(1408)
            .sessionId(-123)
            .streamId(1001)
            .strippedChannel("aeron:udp?endpoint=localhost:40123")
            .originalChannel("aeron:udp?endpoint=localhost:40123|alias=x")
            .sourceIdentity("127.0.0.1:54321")
            .encodedLength();
        write(out, "recording_descriptor", buffer, length + 8);

        final byte[] credentials = { 1, 2, 3 };
        length = new AuthConnectRequestEncoder()
            .wrapAndApplyHeader(buffer, 0, new io.aeron.archive.codecs.MessageHeaderEncoder())
            .correlationId(99)
            .responseStreamId(20)
            .version(AeronArchiveVersion())
            .responseChannel("aeron:ipc")
            .putEncodedCredentials(credentials, 0, credentials.length)
            .clientInfo("rust-interop")
            .encodedLength();
        write(out, "auth_connect_request", buffer, length + 8);

        final ClusterMembersExtendedResponseEncoder members = new ClusterMembersExtendedResponseEncoder()
            .wrapAndApplyHeader(buffer, 0, new io.aeron.cluster.codecs.MessageHeaderEncoder())
            .correlationId(5)
            .currentTimeNs(123456789L)
            .leaderMemberId(1)
            .memberId(2);
        final ClusterMembersExtendedResponseEncoder.ActiveMembersEncoder active = members.activeMembersCount(2);
        for (int i = 0; i < 2; i++)
        {
            active.next()
                .leadershipTermId(10 + i)
                .logPosition(1000 + i)
                .timeOfLastAppendNs(2000 + i)
                .memberId(i)
                .ingressEndpoint("in" + i)
                .consensusEndpoint("co" + i)
                .logEndpoint("lo" + i)
                .catchupEndpoint("ca" + i)
                .archiveEndpoint("ar" + i);
        }
        members.passiveMembersCount(0);
        write(out, "cluster_members_extended_response", buffer, members.encodedLength() + 8);

        length = new SessionEventEncoder()
            .wrapAndApplyHeader(buffer, 0, new io.aeron.cluster.codecs.MessageHeaderEncoder())
            .clusterSessionId(77)
            .correlationId(88)
            .leadershipTermId(3)
            .leaderMemberId(0)
            .code(EventCode.OK)
            .version(2)
            .leaderHeartbeatTimeoutNs(10_000_000_000L)
            .detail("")
            .encodedLength();
        write(out, "session_event", buffer, length + 8);
    }

    private static int AeronArchiveVersion()
    {
        return (1 << 16) | (2 << 8) | 3;
    }

    private static void write(final Path dir, final String name, final ExpandableArrayBuffer buffer, final int length)
        throws Exception
    {
        final byte[] bytes = Arrays.copyOf(buffer.byteArray(), length);
        Files.write(dir.resolve(name + ".bin"), bytes);
    }
}
