package com.orangemoon.skypool;

import java.util.concurrent.CountDownLatch;

/**
 * 带 {@code byte[]} 负载的普通任务（<b>不</b>实现 {@link com.orangemoon.skypool.memory.MemorySizeAware}），
 * 用于验证默认反射估算器能扫描到直接持有的字节数组。
 */
class BytePayloadTask implements Runnable {

    private final byte[] payload;
    private final CountDownLatch done;

    BytePayloadTask(byte[] payload, CountDownLatch done) {
        this.payload = payload;
        this.done = done;
    }

    byte[] payload() {
        return payload;
    }

    @Override
    public void run() {
        // 触达一下负载，避免被优化；真实场景下业务会处理该数组。
        if (payload.length > 0) {
            payload[0] = (byte) (payload[0] + 1);
        }
        if (done != null) {
            done.countDown();
        }
    }
}
