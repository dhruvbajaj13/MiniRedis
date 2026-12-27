package miniredis.server;

import miniredis.commands.CommandHandler;
import miniredis.expiry.TTLManager;
import miniredis.persistence.WALManager;
import miniredis.protocol.*;
import miniredis.replication.ReplicaClient;
import miniredis.storage.StorageEngine;

import java.io.*;
import java.net.*;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;

/** Thread-per-client TCP server. */
public final class DatabaseServer implements AutoCloseable {
    private static final int MAX_CLIENTS = 500;

    private final ServerSocket server;
    private final CommandHandler handler;
    private final ExecutorService pool = Executors.newCachedThreadPool();
    private final String password; // null = no auth
    private final Set<Socket> clients = ConcurrentHashMap.newKeySet();

    public DatabaseServer(String host, int port, CommandHandler handler) throws IOException {
        this(host, port, handler, null);
    }

    public DatabaseServer(String host, int port, CommandHandler handler, String password) throws IOException {
        this.password = password;
        this.handler = handler;
        this.server = new ServerSocket(port, 128, InetAddress.getByName(host));
    }

    public int port() { return server.getLocalPort(); }

    public void serve() {
        while (!server.isClosed()) {
            try {
                Socket client = server.accept();
                if (clients.size() >= MAX_CLIENTS) {
                    client.close();
                    continue;
                }
                clients.add(client);
                pool.execute(() -> handle(client));
            } catch (IOException e) {
                if (!server.isClosed()) System.err.println("Accept failed: " + e.getMessage());
            }
        }
    }

    private void handle(Socket socket) {
        try (socket;
             InputStream in = new BufferedInputStream(socket.getInputStream());
             OutputStream out = new BufferedOutputStream(socket.getOutputStream())) {
            socket.setTcpNoDelay(true);
            RespParser parser = new RespParser(in, true);
            Session session = new Session(handler, password);
            try {
                List<String> cmd;
                while ((cmd = parser.readCommand()) != null) {
                    if (cmd.isEmpty()) continue;
                    if (cmd.get(0).equalsIgnoreCase("QUIT")) {
                        out.write(Resp.bytes(Resp.OK));
                        break;
                    }
                    if (cmd.get(0).equalsIgnoreCase("SYNC") && session.isAuthenticated() && !handler.isReplica()) {
                        handler.serveReplica(socket, out);
                        break;
                    }
                    out.write(Resp.bytes(session.execute(cmd)));
                    if (in.available() == 0) out.flush(); // batches pipelined replies
                }
            } catch (EOFException ignored) {
                // client left in the middle of a command
            } catch (IOException e) {
                out.write(Resp.bytes(Resp.error("ERR protocol error: " + e.getMessage())));
            }
            out.flush();
        } catch (IOException ignored) {
            // connection dropped
        } finally {
            clients.remove(socket);
        }
    }

    @Override public void close() throws IOException {
        server.close();
        for (Socket s : clients) s.close();
        pool.shutdown();
        try {
            pool.awaitTermination(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    public static void main(String[] args) throws IOException {
        Map<String, String> opts = new HashMap<>(Map.of(
                "--host", "127.0.0.1", "--port", "6379", "--shards", "32",
                "--wal", "miniredis.wal", "--fsync", "everysec",
                "--maxkeys", "0", "--password", "",
                "--replicaof", "none"));
        for (int i = 0; i < args.length; i += 2) {
            if (!opts.containsKey(args[i]) || i + 1 >= args.length) {
                System.err.println("Options: " + opts.keySet() + " (use --wal none to disable persistence)");
                System.exit(1);
            }
            opts.put(args[i], args[i + 1]);
        }
        String password = opts.get("--password").isEmpty() ? null : opts.get("--password");
        if (password == null && !InetAddress.getByName(opts.get("--host")).isLoopbackAddress()) {
            System.err.println("Refusing to listen beyond localhost without --password");
            System.exit(1);
        }
        StorageEngine engine = new StorageEngine(Integer.parseInt(opts.get("--shards")),
                Integer.parseInt(opts.get("--maxkeys")));
        CommandHandler handler = new CommandHandler(engine);
        // Bind first: a second instance must fail before it touches the WAL.
        DatabaseServer db = new DatabaseServer(opts.get("--host"), Integer.parseInt(opts.get("--port")), handler, password);
        String primary = opts.get("--replicaof");
        ReplicaClient replica = null;
        if (!primary.equals("none")) {
            int colon = primary.lastIndexOf(':');
            if (colon < 1) {
                System.err.println("Use --replicaof host:port");
                System.exit(1);
            }
            // A replica keeps no WAL: it takes a fresh snapshot each time it connects.
            replica = new ReplicaClient(primary.substring(0, colon),
                    Integer.parseInt(primary.substring(colon + 1)), password, handler);
        } else if (!opts.get("--wal").equals("none")) {
            handler.enablePersistence(Path.of(opts.get("--wal")),
                    WALManager.Sync.valueOf(opts.get("--fsync").toUpperCase(Locale.ROOT)));
        }
        TTLManager ttl = new TTLManager(engine, 100);
        ReplicaClient link = replica;
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                if (link != null) link.close();
                db.close();
                ttl.close();
                handler.close();
            } catch (IOException e) {
                System.err.println("Shutdown error: " + e.getMessage());
            }
        }));
        System.out.println("MiniRedis listening on " + opts.get("--host") + ":" + db.port());
        db.serve();
    }
}
