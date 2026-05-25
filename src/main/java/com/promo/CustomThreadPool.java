package com.promo;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Собственная реализация пула потоков для курсовой работы.
 * Название: CustomThreadPool
 *
 * @author Student Ivanov
 */
public class CustomThreadPool implements CustomExecutor {

    private final int corePoolSize;
    private final int maxPoolSize;
    private final long keepAliveTime;
    private final TimeUnit timeUnit;
    private final int queueSize;
    private final int minSpareThreads;

    private final List<Worker> workers = new ArrayList<>();
    private final List<BlockingQueue<Runnable>> taskQueues = new ArrayList<>();

    private final ThreadFactory threadFactory;
    private volatile boolean isShutdown = false;
    private final AtomicInteger queueIndex = new AtomicInteger(0);

    public CustomThreadPool(int corePoolSize, int maxPoolSize, long keepAliveTime,
                            TimeUnit timeUnit, int queueSize, int minSpareThreads) {

        this.corePoolSize = corePoolSize;
        this.maxPoolSize = maxPoolSize;
        this.keepAliveTime = keepAliveTime;
        this.timeUnit = timeUnit;
        this.queueSize = queueSize;
        this.minSpareThreads = minSpareThreads;

        this.threadFactory = new CustomThreadFactory();

        // Создаём начальные потоки
        for (int i = 0; i < corePoolSize; i++) {
            createNewWorker();
        }
    }

    private void createNewWorker() {
        BlockingQueue<Runnable> queue = new LinkedBlockingQueue<>(queueSize);
        taskQueues.add(queue);

        Worker worker = new Worker(queue);
        Thread thread = threadFactory.newThread(worker);
        workers.add(worker);
        thread.start();

        System.out.println("[Pool] Создан новый worker. Всего: " + workers.size());
    }

    @Override
    public void execute(Runnable command) {
        if (isShutdown) {
            System.out.println("[Rejected] Задача отклонена — пул остановлен");
            return;
        }

        // Round-Robin распределение по очередям
        int index = queueIndex.getAndIncrement() % taskQueues.size();
        BlockingQueue<Runnable> targetQueue = taskQueues.get(index);

        if (targetQueue.offer(command)) {
            System.out.println("[Pool] Задача принята в очередь #" + index);
            ensureEnoughSpareThreads();
        } else {
            // Пытаемся создать новый поток, если не достигли максимума
            if (workers.size() < maxPoolSize) {
                createNewWorker();
                taskQueues.get(taskQueues.size() - 1).offer(command);
            } else {
                System.out.println("[Rejected] Задача " + command + " отклонена — переполнение!");
            }
        }
    }

    private void ensureEnoughSpareThreads() {
        if (workers.size() >= maxPoolSize) return;

        long idleWorkers = workers.stream().filter(w -> !w.isBusy()).count();
        if (idleWorkers < minSpareThreads) {
            createNewWorker();
        }
    }

    @Override
    public <T> Future<T> submit(Callable<T> callable) {
        FutureTask<T> futureTask = new FutureTask<>(callable);
        execute(futureTask);
        return futureTask;
    }

    @Override
    public void shutdown() {
        isShutdown = true;
        System.out.println("[Pool] Инициирована остановка пула...");
        for (Worker worker : workers) {
            worker.stopGracefully();
        }
    }

    @Override
    public void shutdownNow() {
        isShutdown = true;
        System.out.println("[Pool] Принудительная остановка (shutdownNow)");
        for (Worker worker : workers) {
            worker.stopImmediately();
        }
    }

    // ==================== Внутренние классы ====================

    private class CustomThreadFactory implements ThreadFactory {
        private final AtomicInteger counter = new AtomicInteger(0);

        @Override
        public Thread newThread(Runnable r) {
            String name = "MyPool-worker-" + counter.incrementAndGet();
            System.out.println("[ThreadFactory] Создаётся поток: " + name);
            return new Thread(r, name);
        }
    }

    private class Worker implements Runnable {
        private final BlockingQueue<Runnable> queue;
        private volatile boolean running = true;
        private volatile boolean busy = false;

        public Worker(BlockingQueue<Runnable> queue) {
            this.queue = queue;
        }

        @Override
        public void run() {
            while (running) {
                try {
                    Runnable task = queue.poll(keepAliveTime, timeUnit);

                    if (task != null) {
                        busy = true;
                        System.out.println("[Worker] " + Thread.currentThread().getName() +
                                " начал выполнение задачи");
                        task.run();
                        busy = false;
                    } else if (workers.size() > corePoolSize) {
                        // Таймаут бездействия
                        System.out.println("[Worker] " + Thread.currentThread().getName() +
                                " — таймаут простоя, завершаюсь");
                        running = false;
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            System.out.println("[Worker] " + Thread.currentThread().getName() + " завершил работу.");
        }

        public void stopGracefully() {
            running = false;
        }

        public void stopImmediately() {
            running = false;
            queue.clear();
        }

        public boolean isBusy() {
            return busy;
        }
    }
}