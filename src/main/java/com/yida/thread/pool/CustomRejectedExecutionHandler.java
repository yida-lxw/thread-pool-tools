package com.yida.thread.pool;

/**
 * 自定义拒绝执行处理器接口
 * 用于处理无法被ThreadPoolExecutorCustomized执行的任务
 *
 * @author yida
 */
@FunctionalInterface
public interface CustomRejectedExecutionHandler {

    /**
     * 当任务无法被执行时调用此方法
     *
     * @param r        无法执行的任务
     * @param executor 尝试执行任务的线程池
     */
    void rejectedExecution(Runnable r, ThreadPoolExecutorCustomized executor);
}