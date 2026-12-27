package miniredis.protocol;

import java.nio.charset.StandardCharsets;
import java.util.Collection;

/** Builds RESP replies. */
public final class Resp {
    private Resp() {}

    public static final String OK = "+OK\r\n";
    public static final String NIL = "$-1\r\n";

    public static String simple(String s) { return "+" + s + "\r\n"; }

    public static String error(String message) {
        return "-" + message.replace('\r', ' ').replace('\n', ' ') + "\r\n";
    }

    public static String integer(long n) { return ":" + n + "\r\n"; }

    public static String bulk(String s) {
        return s == null ? NIL : "$" + s.length() + "\r\n" + s + "\r\n";
    }

    public static String array(Collection<String> items) {
        StringBuilder sb = new StringBuilder("*").append(items.size()).append("\r\n");
        for (String item : items) sb.append(bulk(item));
        return sb.toString();
    }

    public static byte[] bytes(String s) { return s.getBytes(StandardCharsets.ISO_8859_1); }
}
