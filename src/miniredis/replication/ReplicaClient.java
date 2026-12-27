package miniredis.replication;

import miniredis.commands.CommandHandler;
import miniredis.protocol.*;

import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.util.*;

/** Replica side: pulls a snapshot, then applies the primary's writes. Reconnects forever. */
public final class ReplicaClient implements AutoCloseable {
    private final String host;
    private final int port;
    private final String password;
    private final CommandHandler handler;
    private final Thread thread = new Thread(this::run, "replica");
    private volatile Socket socket;
    private volatile boolean running = true;

    public ReplicaClient(String host, int port, String password, CommandHandler handler) {
        this.host = host;
        this.port = port;
        this.password = password;
        this.handler = handler;
        handler.becomeReplica(thread);
        thread.setDaemon(true);
        thread.start();
    }

    private void run() {
        while (running) {
            try {
                sync();
            } catch (IOException | RuntimeException e) {
                if (running) System.err.println("Replication link down: " + e.getMessage());
            }
            handler.setLinkUp(false);
            try {
                Thread.sleep(500);
            } catch (InterruptedException e) {
                return;
            }
        }
    }

    private void sync() throws IOException {
        try (Socket s = new Socket()) {
            socket = s;
            if (!running) return;
            s.connect(new InetSocketAddress(host, port), 3000);
            s.setSoTimeout(5000); // the primary pings every second
            InputStream in = new BufferedInputStream(s.getInputStream());
            OutputStream out = s.getOutputStream();
            if (password != null) {
                String raw = new String(password.getBytes(StandardCharsets.UTF_8), StandardCharsets.ISO_8859_1);
                out.write(Resp.bytes(Resp.array(List.of("AUTH", raw))));
                if (!new String(in.readNBytes(5), StandardCharsets.ISO_8859_1).equals(Resp.OK)) {
                    throw new IOException("authentication failed");
                }
            }
            out.write(Resp.bytes(Resp.array(List.of("SYNC"))));
            RespParser parser = new RespParser(in, false);
            List<List<String>> group = null;
            List<String> cmd;
            while (running && (cmd = parser.readCommand()) != null) {
                String name = cmd.get(0);
                if (name.equals("PING")) continue;
                if (name.equals("MULTI")) {
                    group = new ArrayList<>();
                } else if (name.equals("EXEC") && group != null) {
                    handler.executeTransaction(group); // atomic, so readers never see half a snapshot
                    handler.setLinkUp(true);
                    group = null;
                } else if (group != null) {
                    group.add(cmd);
                } else if (handler.execute(cmd).startsWith("-")) {
                    throw new IOException("could not apply " + name);
                }
            }
        }
    }

    @Override public void close() {
        running = false;
        try {
            if (socket != null) socket.close();
            thread.interrupt();
            thread.join(3000);
        } catch (IOException ignored) {
            // shutting down anyway
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
