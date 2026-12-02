// Upstream (Java) archive client for the Phase 2 interop suite. With its own embedded Java
// media driver it connects to an archive's UDP control channel and performs record, list,
// replay and purge, verifying the replayed messages (see interop/src/payload.rs).
//
// Usage: java -cp aeron-all.jar InteropArchiveClient.java <aeronDir> <controlChannel>
//            <recordChannel> <replayChannel> <streamId> <count> <timeoutSeconds>
import io.aeron.Aeron;
import io.aeron.ExclusivePublication;
import io.aeron.FragmentAssembler;
import io.aeron.Subscription;
import io.aeron.archive.client.AeronArchive;
import io.aeron.archive.codecs.SourceLocation;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import io.aeron.logbuffer.FragmentHandler;
import org.agrona.concurrent.UnsafeBuffer;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;

public class InteropArchiveClient
{
    private static long received = 0;
    private static String failure = null;

    public static void main(final String[] args) throws Exception
    {
        final String aeronDir = args[0];
        final String controlChannel = args[1];
        final String recordChannel = args[2];
        final String replayChannel = args[3];
        final int streamId = Integer.parseInt(args[4]);
        final int count = Integer.parseInt(args[5]);
        final long deadline = System.currentTimeMillis() + Long.parseLong(args[6]) * 1000;

        final MediaDriver.Context driverCtx = new MediaDriver.Context()
            .aeronDirectoryName(aeronDir)
            .dirDeleteOnStart(true)
            .dirDeleteOnShutdown(true)
            .threadingMode(ThreadingMode.SHARED)
            .termBufferSparseFile(true);

        try (MediaDriver driver = MediaDriver.launchEmbedded(driverCtx);
            Aeron aeron = Aeron.connect(new Aeron.Context().aeronDirectoryName(aeronDir));
            AeronArchive archive = AeronArchive.connect(new AeronArchive.Context()
                .aeron(aeron)
                .controlRequestChannel(controlChannel)
                .controlRequestStreamId(10)
                .controlResponseChannel("aeron:udp?endpoint=localhost:0")
                .messageTimeoutNs(30_000_000_000L)))
        {
            System.out.println("CONNECTED controlSessionId=" + archive.controlSessionId() +
                " archiveId=" + archive.archiveId());

            // Record.
            final long subscriptionId = archive.startRecording(
                recordChannel, streamId, SourceLocation.REMOTE, true);
            final long stopPosition;
            final int sessionId;
            try (ExclusivePublication publication = aeron.addExclusivePublication(recordChannel, streamId))
            {
                while (!publication.isConnected())
                {
                    check(deadline, "record publication not connected");
                    Thread.sleep(1);
                }
                sessionId = publication.sessionId();
                final UnsafeBuffer buffer = new UnsafeBuffer(ByteBuffer.allocateDirect(4096));
                for (int i = 0; i < count; i++)
                {
                    final int length = message(buffer, i);
                    while (publication.offer(buffer, 0, length) < 0)
                    {
                        check(deadline, "offer " + i);
                        Thread.yield();
                    }
                }
                stopPosition = publication.position();
                // Closing with linger lets the recording drain and auto-stop at end of stream.
            }
            long recordingId;
            while ((recordingId = archive.findLastMatchingRecording(
                0, recordChannel.substring(recordChannel.indexOf("endpoint=")), streamId, sessionId)) < 0)
            {
                check(deadline, "recording lookup");
                Thread.sleep(1);
            }
            while (archive.getStopPosition(recordingId) != stopPosition)
            {
                check(deadline, "recording did not stop at " + stopPosition);
                Thread.sleep(1);
            }
            System.out.println("RECORDED recordingId=" + recordingId + " stopPosition=" + stopPosition +
                " subscriptionId=" + subscriptionId);

            // List.
            final long[] listed = { -1, -1 };
            final int n = archive.listRecording(recordingId,
                (controlSessionId, correlationId, id, startTimestamp, stopTimestamp, startPosition,
                stopPos, initialTermId, segmentFileLength, termBufferLength, mtuLength, sessId,
                strmId, strippedChannel, originalChannel, sourceIdentity) ->
                {
                    listed[0] = stopPos;
                    listed[1] = strmId;
                });
            if (1 != n || listed[0] != stopPosition || listed[1] != streamId)
            {
                fail("list returned " + n + " stop=" + listed[0] + " stream=" + listed[1]);
            }
            System.out.println("LISTED");

            // Replay.
            final int replayStreamId = streamId + 1;
            try (Subscription subscription = aeron.addSubscription(replayChannel, replayStreamId))
            {
                final long replaySessionId = archive.startReplay(
                    recordingId, 0, stopPosition, replayChannel, replayStreamId);
                final FragmentAssembler assembler = new FragmentAssembler(verifier());
                while (received < count && null == failure)
                {
                    check(deadline, "replay received " + received + " of " + count);
                    if (0 == subscription.poll(assembler, 100))
                    {
                        Thread.yield();
                    }
                }
                if (null != failure)
                {
                    fail(failure);
                }
                System.out.println("REPLAYED " + received + " replaySessionId=" + replaySessionId);
            }

            // Purge.
            archive.purgeRecording(recordingId);
            if (0 != archive.listRecording(recordingId, (a, b, c, d, e, f, g, h, i, j, k, l, m, o, p, q) -> {}))
            {
                fail("recording still listed after purge");
            }
            System.out.println("PURGED");
        }
        System.out.println("ARCHIVE CLIENT OK");
    }

    /// Message `i`: little-endian index, then bytes (index + j); lengths vary across the MTU.
    private static int message(final UnsafeBuffer buffer, final int i)
    {
        final int length = 8 + (i * 97) % 3000;
        buffer.putLong(0, i, ByteOrder.LITTLE_ENDIAN);
        for (int j = 8; j < length; j++)
        {
            buffer.putByte(j, (byte)(i + j));
        }
        return length;
    }

    private static FragmentHandler verifier()
    {
        return (buffer, offset, length, header) ->
        {
            if (null != failure)
            {
                return;
            }
            final long index = buffer.getLong(offset, ByteOrder.LITTLE_ENDIAN);
            final int expectedLength = 8 + (int)((index * 97) % 3000);
            if (index != received || length != expectedLength)
            {
                failure = "expected message " + received + " got " + index + " length " + length;
                return;
            }
            for (int j = 8; j < length; j++)
            {
                if (buffer.getByte(offset + j) != (byte)(index + j))
                {
                    failure = "message " + index + " wrong byte at " + j;
                    return;
                }
            }
            received++;
        };
    }

    private static void check(final long deadline, final String what)
    {
        if (System.currentTimeMillis() > deadline)
        {
            fail("timed out: " + what);
        }
    }

    private static void fail(final String reason)
    {
        System.out.println("FAILED " + reason);
        System.exit(1);
    }
}
