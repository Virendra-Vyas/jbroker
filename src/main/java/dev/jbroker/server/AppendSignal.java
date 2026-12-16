package dev.jbroker.server;

/**
 * Wakes long-polling Fetch requests when new data is appended. A version counter avoids lost
 * wake-ups: a fetch reads the version, checks the logs, and only waits if nothing has been
 * appended since it read the version.
 */
final class AppendSignal {
    private long version;

    synchronized long version() { return version; }

    synchronized void bump() {
        version++;
        notifyAll();
    }

    synchronized void awaitChange(long seen, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (version == seen) {
            long left = deadline - System.currentTimeMillis();
            if (left <= 0) return;
            wait(left);
        }
    }
}
