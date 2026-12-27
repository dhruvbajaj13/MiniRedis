package miniredis.server;

import miniredis.commands.CommandHandler;
import miniredis.protocol.Resp;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;

/** Per-connection state: authentication and the MULTI queue. */
public final class Session {
    private static final int MAX_QUEUED = 1000;

    private final CommandHandler handler;
    private final String password;
    private boolean authenticated;
    private List<List<String>> queue; // non-null while inside MULTI
    private boolean aborted;

    public Session(CommandHandler handler, String password) {
        this.handler = handler;
        this.password = password;
        this.authenticated = password == null;
    }

    boolean isAuthenticated() { return authenticated; }

    public String execute(List<String> args) {
        String name = args.get(0).toUpperCase(Locale.ROOT);
        if (name.equals("AUTH")) {
            if (args.size() != 2 || password == null) return Resp.error("ERR invalid AUTH");
            authenticated = MessageDigest.isEqual(args.get(1).getBytes(StandardCharsets.ISO_8859_1),
                    password.getBytes(StandardCharsets.UTF_8));
            return authenticated ? Resp.OK : Resp.error("WRONGPASS invalid password");
        }
        if (!authenticated) return Resp.error("NOAUTH Authentication required");

        if (handler.isReplica() && CommandHandler.isWrite(name)) {
            aborted = true;
            return Resp.error("READONLY You can't write against a replica");
        }

        switch (name) {
            case "MULTI":
                if (queue != null) return Resp.error("ERR MULTI calls can not be nested");
                queue = new ArrayList<>();
                aborted = false;
                return Resp.OK;
            case "DISCARD":
                if (queue == null) return Resp.error("ERR DISCARD without MULTI");
                queue = null;
                return Resp.OK;
            case "EXEC": {
                if (queue == null) return Resp.error("ERR EXEC without MULTI");
                List<List<String>> batch = queue;
                queue = null;
                if (aborted) return Resp.error("EXECABORT Transaction discarded because of previous errors");
                return handler.executeTransaction(batch);
            }
            default:
                if (queue == null) return handler.execute(args);
                if (!CommandHandler.isKnown(name) || name.equals("COMPACT") || queue.size() >= MAX_QUEUED) {
                    aborted = true;
                    return Resp.error("ERR command cannot be queued");
                }
                queue.add(args);
                return Resp.simple("QUEUED");
        }
    }
}
