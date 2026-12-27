package miniredis.replication;

import java.io.*;
import java.net.Socket;
import java.util.List;
import java.util.concurrent.*;

/** Primary side: fans every write out to the connected replicas. Replication is asynchronous. */
public final class ReplicationHub {
    private static final int MAX_BACKLOG = 100_000;
    private static final byte[] PING = "*1\r\n$4\r\nPING\r\n".getBytes();

    public static final class Follower {
        private final BlockingQueue<byte[]> queue = new LinkedBlockingQueue<>(MAX_BACKLOG);
        private final Socket socket;
        private volatile boolean dropped;

        private Follower(Socket socket) { this.socket = socket; }
    }

    private final List<Follower> followers = new CopyOnWriteArrayList<>();

    public boolean hasFollowers() { return !followers.isEmpty(); }

    public int count() { return followers.size(); }

    /** The caller must hold all shard locks, so no write falls between snapshot and stream. */
    public Follower register(Socket socket, byte[] snapshot) {
        Follower f = new Follower(socket);
        f.queue.add(snapshot);
        followers.add(f);
        return f;
    }

    /** Never blocks a writer: a replica that falls too far behind is cut off and resyncs. */
    public void publish(byte[] record) {
        for (Follower f : followers) {
            if (!f.queue.offer(record)) {
                f.dropped = true;
                followers.remove(f);
                try {
                    f.socket.close();
                } catch (IOException ignored) {
                    // already closed
                }
            }
        }
    }

    /** Runs on the connection's thread until the replica goes away. */
    public void stream(Follower f, OutputStream out) throws IOException {
        try {
            while (!f.dropped && !f.socket.isClosed()) {
                byte[] record = f.queue.poll(1, TimeUnit.SECONDS);
                out.write(record != null ? record : PING);
                if (f.queue.isEmpty()) out.flush();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            followers.remove(f);
        }
    }
}
