package com.santos.spring_concurrency_parallelism;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class Task {

    private static final Logger LOGGER = LoggerFactory.getLogger(Task.class);

    private final int taskId;

    public Task(int taskId) {
        this.taskId = taskId;
    }

    public void run() {
        LOGGER.info("Processing task '{}'", this.taskId);
        ThreadUtils.sleep(10);
    }
}
