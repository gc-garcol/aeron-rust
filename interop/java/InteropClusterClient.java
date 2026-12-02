// Upstream (Java) cluster client for the Phase 3 interop suite: connects to a cluster through
// its ingress endpoints, sends `count` echo requests (deterministic payloads, see
// interop/src/payload.rs; message i is 8 + (i * 31) % 993 bytes) and checks every response
// arrives in order with matching content. Exits 0 on success.
//
// Usage: java -cp aeron-all.jar InteropClusterClient.java <ingressEndpoints> <count> <timeoutSeconds>
import io.aeron.cluster.client.AeronCluster;
import io.aeron.cluster.client.EgressListener;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import io.aeron.logbuffer.Header;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;

import java.nio.ByteOrder;

public class InteropClusterClient
{
    private static long received = 0;
    private static String failure = null;

    static int length(final long i)
    {
        return 8 + (int)((i * 31) % 993);
    }

    static void fill(final UnsafeBuffer buffer, final long i)
    {
        final int length = length(i);
        buffer.putLong(0, i, ByteOrder.LITTLE_ENDIAN);
        for (int j = 8; j < length; j++)
        {
            buffer.putByte(j, (byte)((i + j) & 0xff));
        }
    }

    public static void main(final String[] args)
    {
        final String endpoints = args[0];
        final long count = Long.parseLong(args[1]);
        final long deadline = System.currentTimeMillis() + Long.parseLong(args[2]) * 1000;

        final EgressListener listener = new EgressListener()
        {
            public void onMessage(
                final long clusterSessionId,
                final long timestamp,
                final DirectBuffer buffer,
                final int offset,
                final int length,
                final Header header)
            {
                if (null != failure)
                {
                    return;
                }
                final long index = buffer.getLong(offset, ByteOrder.LITTLE_ENDIAN);
                if (index != received)
                {
                    failure = "expected echo " + received + " got " + index;
                    return;
                }
                if (length != length(index))
                {
                    failure = "echo " + index + " has length " + length;
                    return;
                }
                for (int j = 8; j < length; j++)
                {
                    if (buffer.getByte(offset + j) != (byte)((index + j) & 0xff))
                    {
                        failure = "echo " + index + " wrong byte at " + j;
                        return;
                    }
                }
                received++;
            }
        };

        final MediaDriver.Context driverCtx = new MediaDriver.Context()
            .threadingMode(ThreadingMode.SHARED)
            .termBufferSparseFile(true)
            .dirDeleteOnStart(true)
            .dirDeleteOnShutdown(true);

        try (MediaDriver driver = MediaDriver.launchEmbedded(driverCtx);
            AeronCluster client = AeronCluster.connect(new AeronCluster.Context()
                .aeronDirectoryName(driver.aeronDirectoryName())
                .egressListener(listener)
                .ingressChannel("aeron:udp?term-length=64k")
                .ingressEndpoints(endpoints)
                .egressChannel("aeron:udp?endpoint=localhost:0")
                .messageTimeoutNs(10_000_000_000L)))
        {
            System.out.println("connected session=" + client.clusterSessionId() + " leader=" + client.leaderMemberId());
            final UnsafeBuffer buffer = new UnsafeBuffer(new byte[1024]);
            long sent = 0;
            while (received < count && null == failure)
            {
                if (System.currentTimeMillis() > deadline)
                {
                    failure = "timeout after " + received + " echoes";
                    break;
                }
                while (sent < count && sent - received < 64)
                {
                    fill(buffer, sent);
                    if (client.offer(buffer, 0, length(sent)) < 0)
                    {
                        break;
                    }
                    sent++;
                }
                if (client.pollEgress() == 0)
                {
                    Thread.onSpinWait();
                }
            }
        }

        if (null != failure)
        {
            System.out.println("FAILED: " + failure);
            System.exit(1);
        }
        System.out.println("OK " + received + " echoes");
    }
}
