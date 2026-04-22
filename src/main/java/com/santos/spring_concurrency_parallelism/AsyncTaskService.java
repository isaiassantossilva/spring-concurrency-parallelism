package com.santos.spring_concurrency_parallelism;

import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

@Service
public class AsyncTaskService {

    @Async
    public CompletableFuture<Void> runAsync(Task task) {
        task.run();
        return CompletableFuture.completedFuture(null);
    }
}
