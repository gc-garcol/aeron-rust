// Upstream (Java) cluster member for the Phase 3 interop suite: a ClusteredMediaDriver (media
// driver, archive, consensus module) plus a ClusteredServiceContainer running an echo service
// that offers every session message back to its session.
//
// Usage: java -cp aeron-all.jar InteropClusterNode.java <memberId> <clusterMembers> <baseDir>
//            <archiveControlPort> <logControlPort> <fresh: true|false>
//
// clusterMembers uses the upstream format `id,ingress,consensus,log,catchup,archive|...`.
// Timeouts come from the usual system properties (aeron.cluster.election.timeout, ...).
import io.aeron.archive.Archive;
import io.aeron.archive.ArchiveThreadingMode;
import io.aeron.archive.client.AeronArchive;
import io.aeron.cluster.ClusteredMediaDriver;
import io.aeron.cluster.ConsensusModule;
import io.aeron.cluster.codecs.CloseReason;
import io.aeron.cluster.service.ClientSession;
import io.aeron.cluster.service.Cluster;
import io.aeron.cluster.service.ClusteredService;
import io.aeron.cluster.service.ClusteredServiceContainer;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import io.aeron.ExclusivePublication;
import io.aeron.Image;
import io.aeron.logbuffer.Header;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.IdleStrategy;
import org.agrona.concurrent.ShutdownSignalBarrier;
import org.agrona.concurrent.NoOpLock;

import java.io.File;

public class InteropClusterNode
{
    static final class EchoService implements ClusteredService
    {
        private IdleStrategy idleStrategy;

        public void onStart(final Cluster cluster, final Image snapshotImage)
        {
            idleStrategy = cluster.idleStrategy();
        }

        public void onSessionOpen(final ClientSession session, final long timestamp)
        {
        }

        public void onSessionClose(final ClientSession session, final long timestamp, final CloseReason reason)
        {
        }

        public void onSessionMessage(
            final ClientSession session,
            final long timestamp,
            final DirectBuffer buffer,
            final int offset,
            final int length,
            final Header header)
        {
            if (null == session)
            {
                return;
            }
            idleStrategy.reset();
            while (session.offer(buffer, offset, length) < 0)
            {
                idleStrategy.idle();
            }
        }

        public void onTimerEvent(final long correlationId, final long timestamp)
        {
        }

        public void onTakeSnapshot(final ExclusivePublication snapshotPublication)
        {
        }

        public void onRoleChange(final Cluster.Role newRole)
        {
            System.out.println("role " + newRole);
        }

        public void onTerminate(final Cluster cluster)
        {
        }
    }

    public static void main(final String[] args)
    {
        final int memberId = Integer.parseInt(args[0]);
        final String clusterMembers = args[1];
        final File baseDir = new File(args[2]);
        final int archiveControlPort = Integer.parseInt(args[3]);
        final int logControlPort = Integer.parseInt(args[4]);
        final boolean fresh = Boolean.parseBoolean(args[5]);

        final String aeronDir = new File(baseDir, "aeron").getAbsolutePath();
        final File clusterDir = new File(baseDir, "cluster");

        final MediaDriver.Context driverCtx = new MediaDriver.Context()
            .aeronDirectoryName(aeronDir)
            .threadingMode(ThreadingMode.SHARED)
            .termBufferSparseFile(true)
            .dirDeleteOnStart(true)
            .dirDeleteOnShutdown(true);

        final Archive.Context archiveCtx = new Archive.Context()
            .aeronDirectoryName(aeronDir)
            .archiveDir(new File(baseDir, "archive"))
            .archiveId(memberId)
            .controlChannel("aeron:udp?endpoint=localhost:" + archiveControlPort)
            .localControlChannel("aeron:ipc?term-length=64k")
            .replicationChannel("aeron:udp?endpoint=localhost:0")
            .recordingEventsEnabled(false)
            .threadingMode(ArchiveThreadingMode.SHARED)
            .deleteArchiveOnStart(fresh);

        final AeronArchive.Context archiveClientCtx = new AeronArchive.Context()
            .lock(NoOpLock.INSTANCE)
            .controlRequestChannel(archiveCtx.localControlChannel())
            .controlRequestStreamId(archiveCtx.localControlStreamId())
            .controlResponseChannel(archiveCtx.localControlChannel())
            .aeronDirectoryName(aeronDir);

        final ConsensusModule.Context consensusCtx = new ConsensusModule.Context()
            .clusterMemberId(memberId)
            .clusterMembers(clusterMembers)
            .clusterDir(clusterDir)
            .ingressChannel("aeron:udp?term-length=64k")
            .logChannel("aeron:udp?term-length=64k|control-mode=manual|control=localhost:" + logControlPort)
            .replicationChannel("aeron:udp?endpoint=localhost:0")
            .archiveContext(archiveClientCtx.clone())
            .deleteDirOnStart(fresh);

        final ClusteredServiceContainer.Context serviceCtx = new ClusteredServiceContainer.Context()
            .aeronDirectoryName(aeronDir)
            .archiveContext(archiveClientCtx.clone())
            .clusterDir(clusterDir)
            .clusteredService(new EchoService());

        try (ClusteredMediaDriver node = ClusteredMediaDriver.launch(driverCtx, archiveCtx, consensusCtx);
            ClusteredServiceContainer container = ClusteredServiceContainer.launch(serviceCtx))
        {
            System.out.println("started member " + memberId);
            new ShutdownSignalBarrier().await();
        }
    }
}
