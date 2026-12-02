package com.orangemoon.skypool;

import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/** 测试用轮询等待工具：条件成立或超时后返回。 */
final class Await {

    private Await() {
    }

    static boolean until(long timeoutMillis, BooleanSupplier condition) throws InterruptedException {
        long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        while (System.nanoTime() < deadlineNanos) {
            if (condition.getAsBoolean()) {
                return true;
            }
            Thread.sleep(20L);
        }
        return condition.getAsBoolean();
    }
}
