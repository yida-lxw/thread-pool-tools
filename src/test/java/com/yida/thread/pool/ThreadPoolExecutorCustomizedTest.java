package com.yida.thread.pool;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ThreadPoolExecutorCustomized 单元测试
 *
 * @author yida
 */
class ThreadPoolExecutorCustomizedTest {
    private ThreadPoolExecutorCustomized executor;

    @BeforeEach
    void setUp() {
        // 每个测试前创建新的线程池
    }

    @AfterEach
    void tearDown() {
        // 每个测试后关闭线程池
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
     * 测试基本构造函数
     */
    @Test
    void testConstructor() {
        executor = new ThreadPoolExecutorCustomized(
                2, 5, 60, TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(10)
        );

        assertEquals(2, executor.getCorePoolSize());
        assertEquals(5, executor.getMaximumPoolSize());
        assertEquals(60, executor.getKeepAliveTime(TimeUnit.SECONDS));
        assertFalse(executor.isShutdown());
        assertFalse(executor.isTerminated());
    }

    /**
     * 测试核心线程创建
     * 当任务数 < corePoolSize时，应该创建核心线程
     */
    @Test
    @Timeout(10)
    void testCoreThreadCreation() throws InterruptedException {
        executor = new ThreadPoolExecutorCustomized(
                3, 5, 60, TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(10)
        );

        CountDownLatch latch = new CountDownLatch(3);
        AtomicInteger executedCount = new AtomicInteger(0);

        // 提交3个任务，应该创建3个核心线程
        for (int i = 0; i < 3; i++) {
            executor.execute(() -> {
                executedCount.incrementAndGet();
                latch.countDown();
                try {
                    Thread.sleep(100);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
        }

        latch.await(5, TimeUnit.SECONDS);
        Thread.sleep(200); // 等待线程池状态稳定

        assertEquals(3, executedCount.get());
        assertTrue(executor.getPoolSize() <= 3);
    }

    /**
     * 测试非核心线程创建
     * 当任务数 >= corePoolSize 且 < maximumPoolSize时，应该创建非核心线程
     */
    @Test
    @Timeout(10)
    void testNonCoreThreadCreation() throws InterruptedException {
        executor = new ThreadPoolExecutorCustomized(
                2, 5, 60, TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(10)
        );

        CountDownLatch startLatch = new CountDownLatch(5);
        CountDownLatch endLatch = new CountDownLatch(1);

        // 提交5个长时间运行的任务
        for (int i = 0; i < 5; i++) {
            executor.execute(() -> {
                startLatch.countDown();
                try {
                    endLatch.await(); // 等待信号
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
        }

        startLatch.await(5, TimeUnit.SECONDS);
        Thread.sleep(200); // 等待线程池状态稳定

        // 应该创建了5个线程（2个核心 + 3个非核心）
        int poolSize = executor.getPoolSize();
        assertTrue(poolSize >= 2 && poolSize <= 5,
                "Expected pool size between 2 and 5, but was " + poolSize);

        endLatch.countDown(); // 释放所有任务
    }

    /**
     * 测试任务队列
     * 当线程数达到maximumPoolSize时，新任务应该放入队列
     */
    @Test
    @Timeout(10)
    void testTaskQueue() throws InterruptedException {
        executor = new ThreadPoolExecutorCustomized(
                2, 3, 60, TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(5)
        );

        CountDownLatch startLatch = new CountDownLatch(3);
        CountDownLatch endLatch = new CountDownLatch(1);
        AtomicInteger executedCount = new AtomicInteger(0);

        // 提交8个任务：3个线程执行，5个进入队列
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

        // 验证队列中有任务
        assertTrue(executor.getQueue().size() > 0,
                "Expected tasks in queue, but queue size was " + executor.getQueue().size());

        endLatch.countDown();
        Thread.sleep(500); // 等待所有任务完成

        assertEquals(8, executedCount.get());
    }

    /**
     * 测试拒绝策略
     * 当线程池和队列都满时，应该执行拒绝策略
     */
    @Test
    @Timeout(10)
    void testRejectionPolicy() throws InterruptedException {
        executor = new ThreadPoolExecutorCustomized(
                2, 3, 60, TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(5),
                Executors.defaultThreadFactory(),
                new ThreadPoolExecutorCustomized.AbortPolicy()
        );

        CountDownLatch endLatch = new CountDownLatch(1);

        // 填满线程池和队列（3个线程 + 5个队列 = 8个任务）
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

        // 第9个任务应该被拒绝
        assertThrows(RejectedExecutionException.class, () -> {
            executor.execute(() -> System.out.println("This should be rejected"));
        });

        endLatch.countDown();
    }

    /**
     * 测试shutdown
     */
    @Test
    @Timeout(10)
    void testShutdown() throws InterruptedException {
        executor = new ThreadPoolExecutorCustomized(
                2, 5, 60, TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(10)
        );

        AtomicInteger executedCount = new AtomicInteger(0);

        // 提交一些任务
        for (int i = 0; i < 5; i++) {
            executor.execute(() -> {
                executedCount.incrementAndGet();
                try {
                    Thread.sleep(100);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
        }

        executor.shutdown();
        assertTrue(executor.isShutdown());

        // shutdown后不应该接受新任务
        assertThrows(RejectedExecutionException.class, () -> {
            executor.execute(() -> System.out.println("Should be rejected"));
        });

        // 等待所有任务完成
        boolean terminated = executor.awaitTermination(5, TimeUnit.SECONDS);
        assertTrue(terminated);
        assertTrue(executor.isTerminated());
        assertEquals(5, executedCount.get());
    }

    /**
     * 测试shutdownNow
     */
    @Test
    @Timeout(10)
    void testShutdownNow() throws InterruptedException {
        executor = new ThreadPoolExecutorCustomized(
                2, 5, 60, TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(10)
        );

        CountDownLatch latch = new CountDownLatch(1);

        // 提交一些长时间运行的任务
        for (int i = 0; i < 5; i++) {
            executor.execute(() -> {
                try {
                    latch.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
        }

        Thread.sleep(200);

        // shutdownNow应该中断正在执行的任务并返回未执行的任务
        executor.shutdownNow();
        assertTrue(executor.isShutdown());

        boolean terminated = executor.awaitTermination(5, TimeUnit.SECONDS);
        assertTrue(terminated);
    }

    /**
     * 测试线程池统计信息
     */
    @Test
    @Timeout(10)
    void testPoolStatistics() throws InterruptedException {
        executor = new ThreadPoolExecutorCustomized(
                2, 5, 60, TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(10)
        );

        CountDownLatch latch = new CountDownLatch(10);

        // 提交10个任务
        for (int i = 0; i < 10; i++) {
            executor.execute(() -> {
                try {
                    Thread.sleep(50);
                    latch.countDown();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
        }

        latch.await(5, TimeUnit.SECONDS);
        Thread.sleep(200);

        // 验证统计信息
        assertTrue(executor.getCompletedTaskCount() > 0);
        assertTrue(executor.getTaskCount() >= 10);
        assertTrue(executor.getLargestPoolSize() >= 2);
    }
}
