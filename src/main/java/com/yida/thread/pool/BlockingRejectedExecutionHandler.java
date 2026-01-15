package com.yida.thread.pool;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.concurrent.TimeUnit;

/**
 * 阻塞式拒绝策略
 * <p>
 * 当任务队列已满时，阻塞用户的提交任务操作，直至任务队列未满。
 * 为了避免死锁，使用带超时的阻塞put操作，并检测是否是worker线程自己提交任务。
 *
 * @author yida
 */
public class BlockingRejectedExecutionHandler implements CustomRejectedExecutionHandler {

    private static final Logger logger = LogManager.getLogger(BlockingRejectedExecutionHandler.class);

    /**
     * 阻塞等待的最大时间（毫秒），默认为无限等待
     */
    private final long maxBlockingTime;

    /**
     * 时间单位
     */
    private final TimeUnit timeUnit;

    /**
     * 构造函数 - 无限等待
     */
    public BlockingRejectedExecutionHandler() {
        this(Long.MAX_VALUE, TimeUnit.MILLISECONDS);
    }

    /**
     * 构造函数 - 指定最大等待时间
     *
     * @param maxBlockingTime 最大阻塞时间
     * @param timeUnit        时间单位
     */
    public BlockingRejectedExecutionHandler(long maxBlockingTime, TimeUnit timeUnit) {
        this.maxBlockingTime = maxBlockingTime;
        this.timeUnit = timeUnit;
        logger.info("BlockingRejectedExecutionHandler created with maxBlockingTime={}{}",
                maxBlockingTime, timeUnit.toString().toLowerCase());
    }

    @Override
    public void rejectedExecution(Runnable r, ThreadPoolExecutorCustomized executor) {
        // 检查线程池是否已关闭
        if (executor.isShutdown()) {
            logger.warn("ThreadPoolExecutor is shutdown, task rejected");
            throw new java.util.concurrent.RejectedExecutionException(
                    "ThreadPoolExecutor has been shutdown");
        }

        // 检查是否是worker线程自己提交任务，避免死锁
        Thread currentThread = Thread.currentThread();
        String threadName = currentThread.getName();

        // 如果是线程池的worker线程提交任务，为避免死锁，直接在当前线程执行
        if (isWorkerThread(executor, currentThread)) {
            logger.warn("Worker thread {} is submitting task, executing in current thread to avoid deadlock",
                    threadName);
            if (!executor.isShutdown()) {
                r.run();
            }
            return;
        }

        // 尝试阻塞式放入队列
        try {
            logger.debug("Task queue is full, blocking thread {} until space available", threadName);
            boolean offered;

            if (maxBlockingTime == Long.MAX_VALUE) {
                // 无限等待
                executor.getQueue().put(r);
                offered = true;
            } else {
                // 带超时的等待
                offered = executor.getQueue().offer(r, maxBlockingTime, timeUnit);
            }

            if (offered) {
                logger.debug("Task successfully added to queue after blocking");
            } else {
                logger.error("Failed to add task to queue after waiting {} {}",
                        maxBlockingTime, timeUnit.toString().toLowerCase());
                throw new java.util.concurrent.RejectedExecutionException(
                        "Task rejected after waiting " + maxBlockingTime + " " + timeUnit);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            logger.error("Thread interrupted while waiting to add task to queue", e);
            throw new java.util.concurrent.RejectedExecutionException(
                    "Thread interrupted while waiting", e);
        }
    }

    /**
     * 检查当前线程是否是线程池的worker线程
     * 通过检查线程名称或线程组来判断
     *
     * @param executor      线程池
     * @param currentThread 当前线程
     * @return true如果是worker线程
     */
    private boolean isWorkerThread(ThreadPoolExecutorCustomized executor, Thread currentThread) {
        // 方法1: 检查线程名称（如果使用默认的ThreadFactory，线程名通常包含"pool"）
        String threadName = currentThread.getName();
        if (threadName.contains("pool-")) {
            return true;
        }

        // 方法2: 检查线程是否在线程池的线程组中
        // 这个方法不够准确，因为ThreadPoolExecutor不直接暴露worker线程信息
        // 但我们可以通过反射或其他方式来判断

        // 方法3: 检查调用栈，看是否包含ThreadPoolExecutor的runWorker方法
        StackTraceElement[] stackTrace = currentThread.getStackTrace();
        for (StackTraceElement element : stackTrace) {
            if (element.getClassName().contains("ThreadPoolExecutor") &&
                    element.getMethodName().equals("runWorker")) {
                return true;
            }
            if (element.getClassName().contains("ThreadPoolExecutorCustomized") &&
                    element.getMethodName().equals("runWorker")) {
                return true;
            }
        }

        return false;
    }

    /**
     * 获取最大阻塞时间
     *
     * @return 最大阻塞时间
     */
    public long getMaxBlockingTime() {
        return maxBlockingTime;
    }

    /**
     * 获取时间单位
     *
     * @return 时间单位
     */
    public TimeUnit getTimeUnit() {
        return timeUnit;
    }
}
