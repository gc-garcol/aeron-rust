// Upstream (Java) subscriber for the interop suite. Receives `count` deterministic messages
// (see interop/src/payload.rs) on `channel`/`streamId` and verifies content and order.
//
// Usage: java -cp aeron-all.jar InteropSubscriber.java <channel> <streamId> <count> <timeoutSeconds>
import io.aeron.Aeron;
import io.aeron.FragmentAssembler;
import io.aeron.Subscription;
import io.aeron.logbuffer.FragmentHandler;
import org.agrona.concurrent.BackoffIdleStrategy;

import java.nio.ByteOrder;

public class InteropSubscriber
{
    private static long received = 0;
    private static String failure = null;

    public static void main(final String[] args)
    {
        final String channel = args[0];
        final int streamId = Integer.parseInt(args[1]);
        final long count = Long.parseLong(args[2]);
        final long timeoutMs = Long.parseLong(args[3]) * 1000;

        final FragmentHandler handler = (buffer, offset, length, header) ->
        {
            if (null != failure)
            {
                return;
            }
            if (length < 8)
            {
                failure = "message " + received + " too short: " + length;
                return;
            }
            final long index = buffer.getLong(offset, ByteOrder.LITTLE_ENDIAN);
            if (index != received)
            {
                failure = "expected message " + received + " got " + index;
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

        try (Aeron aeron = Aeron.connect(new Aeron.Context());
            Subscription subscription = aeron.addSubscription(channel, streamId))
        {
            System.out.println("READY");
            final FragmentAssembler assembler = new FragmentAssembler(handler);
            final BackoffIdleStrategy idle = new BackoffIdleStrategy();
            final long deadline = System.currentTimeMillis() + timeoutMs;
            boolean sawImage = false;
            while (received < count && null == failure)
            {
                if (!sawImage && subscription.imageCount() > 0)
                {
                    sawImage = true;
                    System.out.println("IMAGE " + subscription.imageAtIndex(0).sourceIdentity());
                }
                if (System.currentTimeMillis() > deadline)
                {
                    failure = "timed out after " + received + " of " + count;
                    break;
                }
                idle.idle(subscription.poll(assembler, 256));
            }
        }

        if (null != failure)
        {
            System.out.println("FAILED " + failure);
            System.exit(1);
        }
        System.out.println("RECEIVED " + received + " OK");
    }
}
