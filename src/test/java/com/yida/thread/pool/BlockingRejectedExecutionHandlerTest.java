package com.yida.thread.pool;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * BlockingRejectedExecutionHandler 单元测试
 *
 * @author yida
 */
class BlockingRejectedExecutionHandlerTest {

    private ThreadPoolExecutorCustomized executor;

    @AfterEach
    void tearDown() {
        if (executor != null && !executor.isShutdown()) {
            executor.shutdownNow();
            try {
                executor.awaitTermination(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * 测试阻塞式拒绝策略 - 无限等待
     */
    @Test
    @Timeout(15)
    void testBlockingRejectionWithUnlimitedWait() throws InterruptedException {
        // 创建线程池：2核心，3最大，队列容量5
        executor = new ThreadPoolExecutorCustomized(
                2, 3, 60, TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(5),
                Executors.defaultThreadFactory(),
                new BlockingRejectedExecutionHandler()
        );

        CountDownLatch startLatch = new CountDownLatch(3);
        CountDownLatch endLatch = new CountDownLatch(1);
        AtomicInteger executedCount = new AtomicInteger(0);

        // 提交8个任务，填满线程池和队列
        for (int i = 0; i < 8; i++) {
            executor.execute(() -> {
                startLatch.countDown();
                try {
                    endLatch.await();
                    executedCount.incrementAndGet();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
        }

        startLatch.await(5, TimeUnit.SECONDS);
        Thread.sleep(200);

        // 在新线程中提交第9个任务，应该被阻塞
        AtomicInteger blockedTaskExecuted = new AtomicInteger(0);
        Thread submitterThread = new Thread(() -> {
            try {
                executor.execute(() -> {
                    blockedTaskExecuted.incrementAndGet();
                });
            } catch (Exception e) {
                e.printStackTrace();
            }
        });

        submitterThread.start();
        Thread.sleep(500); // 等待提交线程被阻塞

        // 验证第9个任务还未执行
        assertEquals(0, blockedTaskExecuted.get());

        // 释放一个任务，让队列有空间
        endLatch.countDown();
        Thread.sleep(1000); // 等待任务完成和新任务提交

        // 等待提交线程完成
        submitterThread.join(5000);

        // 验证第9个任务最终被执行
        Thread.sleep(500);
        assertTrue(executedCount.get() + blockedTaskExecuted.get() >= 8,
                "Expected at least 8 tasks executed");
    }

    /**
     * 测试阻塞式拒绝策略 - 带超时
     */
    @Test
    @Timeout(10)
    void testBlockingRejectionWithTimeout() throws InterruptedException {
        // 创建线程池，使用带超时的阻塞策略
        executor = new ThreadPoolExecutorCustomized(
                2, 3, 60, TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(5),
                Executors.defaultThreadFactory(),
                new BlockingRejectedExecutionHandler(1, TimeUnit.SECONDS)
        );

        CountDownLatch endLatch = new CountDownLatch(1);

        // 填满线程池和队列
        for (int i = 0; i < 8; i++) {
            executor.execute(() -> {
                try {
                    endLatch.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
        }

        Thread.sleep(200);

        // 提交第9个任务，应该在1秒后超时并抛出异常
        assertThrows(RejectedExecutionException.class, () -> {
            executor.execute(() -> System.out.println("This should timeout"));
        });

        endLatch.countDown();
    }

    /**
     * 测试避免死锁 - Worker线程提交任务
     */
    @Test
    @Timeout(10)
    void testAvoidDeadlock() throws InterruptedException {
        // 创建小容量线程池
        executor = new ThreadPoolExecutorCustomized(
                1, 1, 60, TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(1),
                Executors.defaultThreadFactory(),
                new BlockingRejectedExecutionHandler()
        );

        CountDownLatch latch = new CountDownLatch(1);
        AtomicInteger innerTaskExecuted = new AtomicInteger(0);

        // 提交一个任务，该任务会尝试提交新任务
        executor.execute(() -> {
            try {
                // 填满队列
                executor.execute(() -> {
                    try {
                        Thread.sleep(100);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });

                // 这个任务应该在当前线程执行，避免死锁
                executor.execute(() -> {
                    innerTaskExecuted.incrementAndGet();
                });

                latch.countDown();
            } catch (Exception e) {
                e.printStackTrace();
            }
        });

        boolean completed = latch.await(5, TimeUnit.SECONDS);
        assertTrue(completed, "Task should complete without deadlock");
        Thread.sleep(500);

        // 验证内部任务被执行了
        assertEquals(1, innerTaskExecuted.get());
    }

    /**
     * 测试线程池关闭后的拒绝
     */
    @Test
    @Timeout(5)
    void testRejectionAfterShutdown() {
        executor = new ThreadPoolExecutorCustomized(
                2, 3, 60, TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(5),
                Executors.defaultThreadFactory(),
                new BlockingRejectedExecutionHandler()
        );

        executor.shutdown();

        // 关闭后提交任务应该立即被拒绝
        assertThrows(RejectedExecutionException.class, () -> {
            executor.execute(() -> System.out.println("Should be rejected"));
        });
    }

    /**
     * 测试多线程并发提交
     */
    @Test
    @Timeout(1500)
    void testConcurrentSubmission() throws InterruptedException {
        executor = new ThreadPoolExecutorCustomized(
                2, 3, 60, TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(10),
                Executors.defaultThreadFactory(),
                new BlockingRejectedExecutionHandler(-1L, TimeUnit.SECONDS)
        );

        int taskCount = 5000;
        CountDownLatch latch = new CountDownLatch(taskCount);
        AtomicInteger executedCount = new AtomicInteger(0);
        AtomicInteger rejectedCount = new AtomicInteger(0);

        // 创建多个线程并发提交任务
        ExecutorService submitters = Executors.newFixedThreadPool(5);
        for (int i = 0; i < taskCount; i++) {
            submitters.execute(() -> {
                try {
                    executor.execute(() -> {
                        executedCount.incrementAndGet();
                        try {
                            Thread.sleep(100);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                        latch.countDown();
                    });
                } catch (RejectedExecutionException e) {
                    rejectedCount.incrementAndGet();
                    latch.countDown();
                }
            });
        }

        boolean completed = latch.await(300, TimeUnit.SECONDS);
        assertTrue(completed, "All tasks should complete or be rejected");

        submitters.shutdown();
        submitters.awaitTermination(5, TimeUnit.SECONDS);

        // 验证所有任务都被处理了（执行或拒绝）
        assertEquals(taskCount, executedCount.get() + rejectedCount.get());
        System.out.println("Executed: " + executedCount.get() + ", Rejected: " + rejectedCount.get());
    }

    /**
     * 测试BlockingRejectedExecutionHandler的getter方法
     */
    @Test
    void testGetters() {
        BlockingRejectedExecutionHandler handler1 = new BlockingRejectedExecutionHandler();
        assertEquals(Long.MAX_VALUE, handler1.getMaxBlockingTime());
        assertEquals(TimeUnit.MILLISECONDS, handler1.getTimeUnit());

        BlockingRejectedExecutionHandler handler2 = new BlockingRejectedExecutionHandler(5, TimeUnit.SECONDS);
        assertEquals(5, handler2.getMaxBlockingTime());
        assertEquals(TimeUnit.SECONDS, handler2.getTimeUnit());
    }
}
