package miniredis.storage;

import java.util.*;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.BiConsumer;

/** Skip list ordered by (score, member) with span counts, plus a HashMap for O(1) score lookup. */
public final class SortedSet {
    private static final int MAX_LEVEL = 32;

    private static final class Node {
        final String member;
        final double score;
        final Node[] next;
        final int[] span; // how many positions next[i] jumps forward

        Node(String member, double score, int level) {
            this.member = member;
            this.score = score;
            next = new Node[level];
            span = new int[level];
        }

        boolean before(double s, String m) {
            return score < s || (score == s && member.compareTo(m) < 0);
        }
    }

    private final Node head = new Node(null, 0, MAX_LEVEL);
    private final Map<String, Double> scores = new HashMap<>();
    private int level = 1;

    public int size() { return scores.size(); }

    public Double score(String member) { return scores.get(member); }

    /** Returns true if the member is new. */
    public boolean add(String member, double score) {
        Double old = scores.get(member);
        if (old != null) {
            if (old == score) return false;
            remove(member);
        }
        Node[] update = new Node[MAX_LEVEL];
        int[] rank = new int[MAX_LEVEL];
        Node x = head;
        for (int i = level - 1; i >= 0; i--) {
            rank[i] = i == level - 1 ? 0 : rank[i + 1];
            while (x.next[i] != null && x.next[i].before(score, member)) {
                rank[i] += x.span[i];
                x = x.next[i];
            }
            update[i] = x;
        }
        int height = 1;
        while (height < MAX_LEVEL && ThreadLocalRandom.current().nextInt(4) == 0) height++;
        for (int i = level; i < height; i++) {
            update[i] = head;
            head.span[i] = scores.size();
        }
        level = Math.max(level, height);
        Node node = new Node(member, score, height);
        for (int i = 0; i < height; i++) {
            node.next[i] = update[i].next[i];
            update[i].next[i] = node;
            node.span[i] = update[i].span[i] - (rank[0] - rank[i]);
            update[i].span[i] = rank[0] - rank[i] + 1;
        }
        for (int i = height; i < level; i++) update[i].span[i]++;
        scores.put(member, score);
        return old == null;
    }

    public boolean remove(String member) {
        Double score = scores.get(member);
        if (score == null) return false;
        Node[] update = new Node[MAX_LEVEL];
        Node x = head;
        for (int i = level - 1; i >= 0; i--) {
            while (x.next[i] != null && x.next[i].before(score, member)) x = x.next[i];
            update[i] = x;
        }
        Node target = x.next[0];
        for (int i = 0; i < level; i++) {
            if (update[i].next[i] == target) {
                update[i].span[i] += target.span[i] - 1;
                update[i].next[i] = target.next[i];
            } else {
                update[i].span[i]--;
            }
        }
        while (level > 1 && head.next[level - 1] == null) level--;
        scores.remove(member);
        return true;
    }

    /** 0-based position, or -1 if absent. O(log n). */
    public int rank(String member) {
        Double score = scores.get(member);
        if (score == null) return -1;
        Node x = head;
        int rank = 0;
        for (int i = level - 1; i >= 0; i--) {
            while (x.next[i] != null
                    && (x.next[i].before(score, member) || x.next[i].member.equals(member))) {
                rank += x.span[i];
                x = x.next[i];
            }
        }
        return rank - 1;
    }

    /** Visits positions from..to inclusive: O(log n) to seek, then O(1) per item. */
    public void range(int from, int to, BiConsumer<String, Double> action) {
        if (from < 0 || from > to || from >= size()) return;
        Node x = head;
        int position = -1;
        for (int i = level - 1; i >= 0; i--) {
            while (x.next[i] != null && position + x.span[i] <= from) {
                position += x.span[i];
                x = x.next[i];
            }
        }
        for (; x != null && position <= to; x = x.next[0], position++) action.accept(x.member, x.score);
    }
}
