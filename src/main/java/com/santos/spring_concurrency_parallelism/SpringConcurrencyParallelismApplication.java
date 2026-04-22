package com.santos.spring_concurrency_parallelism;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableAsync;

@SpringBootApplication
@EnableAsync
public class SpringConcurrencyParallelismApplication {

	public static void main(String[] args) {
		SpringApplication.run(SpringConcurrencyParallelismApplication.class, args);
	}

}
