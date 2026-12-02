package com.orangemoon.skypool;

import com.orangemoon.skypool.memory.MemorySizeAware;

/** 显式自报估算字节数的任务，用于精确验证记账口径。 */
class SizedRunnable implements Runnable, MemorySizeAware {

    private final long bytes;
    private final Runnable action;

    SizedRunnable(long bytes) {
        this(bytes, null);
    }

    SizedRunnable(long bytes, Runnable action) {
        this.bytes = bytes;
        this.action = action;
    }

    @Override
    public long estimatedMemoryBytes() {
        return bytes;
    }

    @Override
    public void run() {
        if (action != null) {
            action.run();
        }
    }
}
