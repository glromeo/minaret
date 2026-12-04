package io.minaret.util;

import java.util.Arrays;
import java.util.function.Consumer;

/**
 * A multicast callback list.
 *
 * emit iterates a snapshot: the handlers live in an immutable array, replaced whole on add and
 * remove. Router's event subscriptions remove their own handler from inside the emit that resolved
 * them, so an emit iterating a live list would trip over that on the ordinary path. Every inbound
 * frame is emitted twice (Connection.onFrame, then Router.handleMessage), so emit reads one volatile
 * array and allocates nothing, where a copy-on-write list's iterator is an object per emit.
 */
public final class Emitter<T> {

    private static final Consumer<?>[] NONE = new Consumer<?>[0];

    @SuppressWarnings("unchecked")
    private volatile Consumer<T>[] handlers = (Consumer<T>[]) NONE;

    public synchronized void add(Consumer<T> handler) {
        Consumer<T>[] current = handlers;
        Consumer<T>[] next = Arrays.copyOf(current, current.length + 1);
        next[current.length] = handler;
        handlers = next;
    }

    /** Removes the first registration of handler, if any. */
    public synchronized void remove(Consumer<T> handler) {
        Consumer<T>[] current = handlers;
        for (int i = 0; i < current.length; i++)
            if (current[i].equals(handler)) {
                Consumer<T>[] next = Arrays.copyOf(current, current.length - 1);
                System.arraycopy(current, i + 1, next, i, current.length - i - 1);
                handlers = next;
                return;
            }
    }

    public boolean isEmpty() {
        return handlers.length == 0;
    }

    /**
     * Invokes every handler. One handler throwing must not stop the rest — a subscriber's bug is not a
     * reason to strand every other subscriber of the same frame — so failures are collected and the
     * first is rethrown once the round is complete.
     */
    public void emit(T value) {
        RuntimeException failure = null;

        for (Consumer<T> handler : handlers) {
            try {
                handler.accept(value);
            } catch (RuntimeException e) {
                if (failure == null) failure = e;
                else failure.addSuppressed(e);
            }
        }

        if (failure != null) throw failure;
    }

}
