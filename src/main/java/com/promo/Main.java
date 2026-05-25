package com.promo;

import java.util.concurrent.TimeUnit;

public class Main {
    public static void main(String[] args) throws InterruptedException {
        System.out.println("=== Запуск демонстрации CustomThreadPool ===\n");

        CustomThreadPool pool = new CustomThreadPool(
                2,      // corePoolSize
                6,      // maxPoolSize
                4,      // keepAliveTime
                TimeUnit.SECONDS,
                8,      // queueSize
                1       // minSpareThreads
        );

        // Отправляем 20 задач
        for (int i = 1; i <= 20; i++) {
            final int taskId = i;
            pool.execute(() -> {
                System.out.println("Задача #" + taskId + " стартовала в " +
                        Thread.currentThread().getName());
                try {
                    Thread.sleep(800 + (taskId % 5) * 100); // разная длительность
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                System.out.println("Задача #" + taskId + " завершена");
            });
        }

        Thread.sleep(10000);
        pool.shutdown();

        System.out.println("\n=== Демонстрация завершена ===");
    }
}