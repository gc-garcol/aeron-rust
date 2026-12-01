// Upstream (Java) publisher for the interop suite. Publishes `count` deterministic messages
// (see interop/src/payload.rs) on `channel`/`streamId` through the driver in -Daeron.dir.
//
// Usage: java -cp aeron-all.jar InteropPublisher.java <channel> <streamId> <count> <length>
import io.aeron.Aeron;
import io.aeron.Publication;
import org.agrona.concurrent.UnsafeBuffer;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;

public class InteropPublisher
{
    public static void main(final String[] args) throws Exception
    {
        final String channel = args[0];
        final int streamId = Integer.parseInt(args[1]);
        final long count = Long.parseLong(args[2]);
        final int length = Math.max(8, Integer.parseInt(args[3]));
        final UnsafeBuffer buffer = new UnsafeBuffer(ByteBuffer.allocateDirect(length));

        try (Aeron aeron = Aeron.connect(new Aeron.Context());
            Publication publication = aeron.addExclusivePublication(channel, streamId))
        {
            System.out.println("READY");
            final long connectDeadline = System.currentTimeMillis() + 30_000;
            while (!publication.isConnected())
            {
                if (System.currentTimeMillis() > connectDeadline)
                {
                    System.out.println("NOT CONNECTED");
                    System.exit(1);
                }
                Thread.sleep(1);
            }
            for (long i = 0; i < count; i++)
            {
                buffer.putLong(0, i, ByteOrder.LITTLE_ENDIAN);
                for (int j = 8; j < length; j++)
                {
                    buffer.putByte(j, (byte)(i + j));
                }
                long result;
                while ((result = publication.offer(buffer, 0, length)) < 0)
                {
                    if (result == Publication.CLOSED || result == Publication.MAX_POSITION_EXCEEDED)
                    {
                        System.out.println("OFFER FAILED " + result);
                        System.exit(1);
                    }
                    Thread.onSpinWait();
                }
            }
            System.out.println("PUBLISHED " + count);
            // The driver drains what is left after the publication closes (linger).
            Thread.sleep(1000);
        }
    }
}
