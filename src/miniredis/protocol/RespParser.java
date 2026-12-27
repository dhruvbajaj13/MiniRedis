package miniredis.protocol;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.*;

/** Reads RESP commands. Bytes map 1:1 to chars (ISO-8859-1), so values stay binary safe. */
public final class RespParser {
    private static final int MAX_ARGS = 10_000;
    private static final int MAX_BULK = 8 * 1024 * 1024;
    private static final long MAX_REQUEST = 32L * 1024 * 1024;
    private static final int MAX_LINE = 64 * 1024;

    private final InputStream in;
    private final boolean allowInline;
    private long consumed;

    public RespParser(InputStream in, boolean allowInline) {
        this.in = in;
        this.allowInline = allowInline;
    }

    /** Bytes read so far. */
    public long consumed() { return consumed; }

    /** Returns null on a clean end of stream; throws EOFException if a command is cut off. */
    public List<String> readCommand() throws IOException {
        int first = in.read();
        if (first == -1) return null;
        consumed++;
        if (first != '*') {
            if (!allowInline) throw new IOException("expected '*'");
            String line = first == '\n' ? "" : ((char) first) + readLine();
            line = line.trim();
            return line.isEmpty() ? new ArrayList<>() : new ArrayList<>(Arrays.asList(line.split("\\s+")));
        }
        int count = parseLength(readLine(), MAX_ARGS);
        List<String> args = new ArrayList<>(Math.min(count, 16));
        long total = 0;
        for (int i = 0; i < count; i++) {
            if (readByte() != '$') throw new IOException("expected '$'");
            int len = parseLength(readLine(), MAX_BULK);
            total += len;
            if (total > MAX_REQUEST) throw new IOException("request too large");
            byte[] data = in.readNBytes(len);
            consumed += data.length;
            if (data.length < len) throw new EOFException();
            if (readByte() != '\r' || readByte() != '\n') throw new IOException("bad bulk terminator");
            args.add(new String(data, StandardCharsets.ISO_8859_1));
        }
        return args;
    }

    private int readByte() throws IOException {
        int b = in.read();
        if (b == -1) throw new EOFException();
        consumed++;
        return b;
    }

    private String readLine() throws IOException {
        StringBuilder sb = new StringBuilder();
        for (int b = readByte(); b != '\n'; b = readByte()) {
            if (sb.length() >= MAX_LINE) throw new IOException("line too long");
            sb.append((char) b);
        }
        int n = sb.length();
        if (n > 0 && sb.charAt(n - 1) == '\r') sb.setLength(n - 1);
        return sb.toString();
    }

    private static int parseLength(String s, int max) throws IOException {
        try {
            int n = Integer.parseInt(s);
            if (n < 0 || n > max) throw new IOException("invalid length");
            return n;
        } catch (NumberFormatException e) {
            throw new IOException("invalid length");
        }
    }
}
