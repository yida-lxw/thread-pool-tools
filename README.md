# 自定义线程池工具 (Thread Pool Tools)

## 项目简介

本项目实现了一个自定义的线程池 `ThreadPoolExecutorCustomized`，它改变了JDK原生线程池的任务提交逻辑，并提供了一个新的阻塞式拒绝策略
`BlockingRejectedExecutionHandler`。

## 核心特性

### 1. 自定义线程池工作原理

与JDK 1.8原生线程池不同，`ThreadPoolExecutorCustomized` 的工作流程如下：

1. **用户提交任务** (execute() / submit())
2. **判断核心线程数是否已满**
    - 未满 → 创建核心线程执行任务
    - 已满 → 创建非核心线程执行任务
3. **判断最大线程数是否已满**
    - 未满 → 创建非核心线程执行任务
    - 已满 → 尝试放入任务队列等待执行
4. **判断任务队列是否已满**
    - 未满 → 放入任务队列等待执行
    - 已满 → 执行拒绝策略

**与JDK原生线程池的区别：**

- JDK原生：核心线程满 → 队列 → 非核心线程 → 拒绝
- 本项目：核心线程满 → 非核心线程 → 队列 → 拒绝

### 2. 阻塞式拒绝策略

`BlockingRejectedExecutionHandler` 是一个新的拒绝策略，当任务队列已满时：

- 阻塞用户的提交任务操作，直至任务队列未满
- 支持设置最大阻塞时间，避免无限等待
- 自动检测死锁风险：如果是worker线程自己提交任务，则在当前线程直接执行，避免死锁

## 项目结构

```
thread-pool-tools/
├── src/
│   ├── main/
│   │   ├── java/com/yida/thread/pool/
│   │   │   ├── ThreadPoolExecutorCustomized.java      # 自定义线程池
│   │   │   ├── CustomRejectedExecutionHandler.java    # 自定义拒绝策略接口
│   │   │   └── BlockingRejectedExecutionHandler.java  # 阻塞式拒绝策略
│   │   └── resources/
│   │       └── log4j2.xml                              # 日志配置
│   └── test/
│       └── java/com/yida/thread/pool/
│           ├── ThreadPoolExecutorCustomizedTest.java           # 线程池测试
│           └── BlockingRejectedExecutionHandlerTest.java       # 拒绝策略测试
├── pom.xml
└── README.md
```

## 使用示例

### 1. 基本使用

```java
// 创建自定义线程池
ThreadPoolExecutorCustomized executor = new ThreadPoolExecutorCustomized(
                2,                                      // 核心线程数
                5,                                      // 最大线程数
                60, TimeUnit.SECONDS,                   // 空闲线程存活时间
                new LinkedBlockingQueue<>(10)           // 任务队列
        );

// 提交任务
executor.

execute(() ->{
        System.out.

println("Task executed by "+Thread.currentThread().

getName());
        });

// 关闭线程池
        executor.

shutdown();
```

### 2. 使用阻塞式拒绝策略

```java
// 创建带阻塞式拒绝策略的线程池（无限等待）
ThreadPoolExecutorCustomized executor = new ThreadPoolExecutorCustomized(
                2, 3, 60, TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(5),
                Executors.defaultThreadFactory(),
                new BlockingRejectedExecutionHandler()  // 无限等待直到队列有空间
        );

// 创建带超时的阻塞式拒绝策略
ThreadPoolExecutorCustomized executor2 = new ThreadPoolExecutorCustomized(
        2, 3, 60, TimeUnit.SECONDS,
        new LinkedBlockingQueue<>(5),
        Executors.defaultThreadFactory(),
        new BlockingRejectedExecutionHandler(5, TimeUnit.SECONDS)  // 最多等待5秒
);
```

### 3. 使用内置拒绝策略

```java
// AbortPolicy: 抛出异常（默认）
new ThreadPoolExecutorCustomized(2,5,60,TimeUnit.SECONDS,
    new LinkedBlockingQueue<>(10),
    new ThreadPoolExecutorCustomized.

AbortPolicy());

// CallerRunsPolicy: 由调用线程执行
        new

ThreadPoolExecutorCustomized(2,5,60,TimeUnit.SECONDS,
    new LinkedBlockingQueue<>(10),
    new ThreadPoolExecutorCustomized.

CallerRunsPolicy());

// DiscardPolicy: 静默丢弃
        new

ThreadPoolExecutorCustomized(2,5,60,TimeUnit.SECONDS,
    new LinkedBlockingQueue<>(10),
    new ThreadPoolExecutorCustomized.

DiscardPolicy());

// DiscardOldestPolicy: 丢弃最旧的任务
        new

ThreadPoolExecutorCustomized(2,5,60,TimeUnit.SECONDS,
    new LinkedBlockingQueue<>(10),
    new ThreadPoolExecutorCustomized.

DiscardOldestPolicy());
```

## 运行测试

```bash
# 编译项目
mvn clean compile

# 运行测试
mvn test

# 打包
mvn package
```

## 技术栈

- JDK 1.8
- Maven 3.9
- JUnit 5.9.3
- Log4j2 2.20.0

## 注意事项

1. **死锁避免**：`BlockingRejectedExecutionHandler` 会自动检测worker线程提交任务的情况，避免死锁
2. **超时设置**：建议在生产环境中使用带超时的阻塞策略，避免线程长时间阻塞
3. **线程池配置**：根据实际业务场景合理配置核心线程数、最大线程数和队列大小

## 作者

yida

## 许可证

本项目仅供学习和研究使用。
