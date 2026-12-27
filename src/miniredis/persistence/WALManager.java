package miniredis.persistence;

import miniredis.protocol.Resp;
import miniredis.protocol.RespParser;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.function.Consumer;

/** Write-ahead log stored as RESP commands. */
public final class WALManager implements AutoCloseable {
    public enum Sync { ALWAYS, EVERYSEC, NO }

    private FileChannel channel;
    private final Path file;
    private final Sync sync;
    private final ScheduledExecutorService syncer;
    private boolean broken;

    /** Replays the existing log into {@code replay}, then opens it for appending. */
    public WALManager(Path file, Sync sync, Consumer<List<String>> replay) throws IOException {
        this.sync = sync;
        this.file = file;
        long valid = Files.exists(file) ? recover(file, replay) : 0;
        channel = FileChannel.open(file, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
        channel.truncate(valid); // drops a half-written record left by a crash
        channel.position(valid);
        if (sync == Sync.EVERYSEC) {
            syncer = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "wal-sync");
                t.setDaemon(true);
                return t;
            });
            syncer.scheduleWithFixedDelay(this::force, 1, 1, TimeUnit.SECONDS);
        } else {
            syncer = null;
        }
    }

    private static long recover(Path file, Consumer<List<String>> replay) throws IOException {
        long valid = 0;
        try (InputStream in = new BufferedInputStream(Files.newInputStream(file))) {
            RespParser parser = new RespParser(in, false);
            try {
                List<String> cmd;
                List<List<String>> transaction = null;
                while ((cmd = parser.readCommand()) != null) {
                    if (cmd.equals(List.of("MULTI"))) {
                        transaction = new ArrayList<>();
                    } else if (cmd.equals(List.of("EXEC")) && transaction != null) {
                        transaction.forEach(replay);
                        transaction = null;
                    } else if (transaction != null) {
                        transaction.add(cmd);
                    } else {
                        replay.accept(cmd);
                    }
                    if (transaction == null) valid = parser.consumed(); // half a transaction is never kept
                }
            } catch (EOFException truncatedTail) {
                System.err.println("WAL: ignoring incomplete last record");
            }
        }
        return valid; // other corruption throws and stops startup instead of losing data silently
    }

    public void append(List<String> command) {
        write(Resp.bytes(Resp.array(command)));
    }

    /** Writes a group as one record that replays completely or not at all. */
    public void appendTransaction(List<List<String>> commands) {
        StringBuilder sb = new StringBuilder(Resp.array(List.of("MULTI")));
        for (List<String> c : commands) sb.append(Resp.array(c));
        write(Resp.bytes(sb.append(Resp.array(List.of("EXEC"))).toString()));
    }

    /** Replaces the log with the given commands. The caller must block all writers. */
    public synchronized void rewrite(Consumer<Consumer<List<String>>> snapshot) throws IOException {
        if (broken) throw new IOException("WAL unavailable after earlier failure");
        Path temp = file.resolveSibling(file.getFileName() + ".tmp");
        try (OutputStream out = new BufferedOutputStream(Files.newOutputStream(temp))) {
            snapshot.accept(c -> {
                try {
                    out.write(Resp.bytes(Resp.array(c)));
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            });
        }
        try (FileChannel c = FileChannel.open(temp, StandardOpenOption.WRITE)) {
            c.force(true);
        }
        channel.close(); // Windows cannot replace an open file
        try {
            Files.move(temp, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally {
            channel = FileChannel.open(file, StandardOpenOption.WRITE);
            channel.position(channel.size());
        }
    }

    private synchronized void write(byte[] bytes) {
        if (broken) throw new UncheckedIOException(new IOException("WAL unavailable after earlier failure"));
        try {
            ByteBuffer buf = ByteBuffer.wrap(bytes);
            while (buf.hasRemaining()) channel.write(buf);
            if (sync == Sync.ALWAYS) channel.force(false);
        } catch (IOException e) {
            broken = true;
            throw new UncheckedIOException(e);
        }
    }

    private synchronized void force() {
        try {
            channel.force(false);
        } catch (IOException e) {
            broken = true;
            System.err.println("WAL sync failed: " + e.getMessage());
        }
    }

    @Override public synchronized void close() throws IOException {
        if (syncer != null) syncer.shutdownNow();
        if (channel.isOpen()) {
            channel.force(false);
            channel.close();
        }
    }
}
