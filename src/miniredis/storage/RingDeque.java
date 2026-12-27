package miniredis.storage;

import java.util.*;

/** Circular buffer: O(1) push/pop at both ends and O(1) get/set by index. */
public final class RingDeque {
    private static final int MIN = 8;
    private String[] items = new String[MIN];
    private int head, size;

    public int size() { return size; }

    public void addFirst(String v) {
        growIfFull();
        head = (head - 1) & (items.length - 1); // capacity is always a power of two
        items[head] = v;
        size++;
    }

    public void addLast(String v) {
        growIfFull();
        items[slot(size)] = v;
        size++;
    }

    public String removeFirst() {
        if (size == 0) throw new NoSuchElementException();
        String v = items[head];
        items[head] = null;
        head = slot(1);
        size--;
        shrinkIfSparse();
        return v;
    }

    public String removeLast() {
        if (size == 0) throw new NoSuchElementException();
        int i = slot(size - 1);
        String v = items[i];
        items[i] = null;
        size--;
        shrinkIfSparse();
        return v;
    }

    public String get(int index) {
        Objects.checkIndex(index, size);
        return items[slot(index)];
    }

    public void set(int index, String v) {
        Objects.checkIndex(index, size);
        items[slot(index)] = v;
    }

    private int slot(int offset) { return (head + offset) & (items.length - 1); }

    private void growIfFull() {
        if (size == items.length) resize(items.length * 2);
    }

    private void shrinkIfSparse() {
        if (items.length > MIN && size < items.length / 4) resize(items.length / 2);
    }

    private void resize(int capacity) {
        String[] next = new String[capacity];
        for (int i = 0; i < size; i++) next[i] = items[slot(i)];
        items = next;
        head = 0;
    }
}
