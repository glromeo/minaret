/**
 * A multicast callback list, mirroring runtime's Emitter.
 *
 * Keeping it a small object rather than extending EventTarget preserves the two properties its
 * users rely on — handlers run in registration order, and synchronously — which an EventTarget's
 * dispatch does not promise in a form worth depending on.
 *
 * One handler throwing must not cost the others their turn (a topic handler and an ack correlator
 * are routinely on the same list), so a throw is reported to the logger and the walk continues.
 */
export class Emitter {

    #handlers = [];

    constructor(log, name) {
        this.log = log;
        this.name = name;
    }

    get count() {
        return this.#handlers.length;
    }

    /**
     * add and remove replace the array rather than change it, so an emit already walking the old one
     * is undisturbed and emit needs no copy of its own. That makes add and remove the copying side,
     * right for long-lived subscribers and wrong for per-request correlation, which is why that lives
     * in ChannelBase's tables rather than in one handler per request here.
     */
    add(handler) {
        this.#handlers = [...this.#handlers, handler];
        return () => this.remove(handler);
    }

    remove(handler) {
        const index = this.#handlers.indexOf(handler);
        if (index >= 0) this.#handlers = this.#handlers.toSpliced(index, 1);
    }

    /**
     * Walks the handlers as they were when it started, so a handler that unsubscribes itself (or
     * subscribes another) mid-emit doesn't shift the list out from under the walk, as Router's `on`
     * correlator does. Every inbound frame is emitted twice (onFrame, then handleMessage), and this
     * copies nothing.
     */
    emit(...args) {
        const handlers = this.#handlers;
        for (let i = 0; i < handlers.length; i++) {
            const handler = handlers[i];
            try {
                handler(...args);
            } catch (error) {
                this.log?.error(`${this.name} handler threw`, error);
            }
        }
    }

}
