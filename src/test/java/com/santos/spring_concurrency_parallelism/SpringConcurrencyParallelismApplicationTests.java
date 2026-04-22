package com.santos.spring_concurrency_parallelism;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.StructuredTaskScope;
import java.util.concurrent.StructuredTaskScope.Joiner;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;
import java.util.stream.Stream;

@SpringBootTest
class SpringConcurrencyParallelismApplicationTests {

	private static final Logger LOGGER = LoggerFactory.getLogger(SpringConcurrencyParallelismApplicationTests.class);

	private static final ScopedValue<String> CORRELATION_ID = ScopedValue.newInstance();

	@Autowired
	private AsyncTaskService asyncTaskService;

	List<Task> tasks = List.of(
			new Task(1),
			new Task(2),
			new Task(3),
			new Task(4),
			new Task(5),
			new Task(6),
			new Task(7),
			new Task(8),
			new Task(9),
			new Task(10)
	);

	@Test
	void contextLoads() {
	}

	/**
	 * Baseline sequencial. Use quando:
	 * - Tarefas são rápidas e o overhead de threads não compensa.
	 * - A ordem importa ou há dependência linear entre itens.
	 * - Debug/baseline de performance para comparar com versões paralelas.
	 */
	@Test
	void shouldRunSequentiallyAsBaseline() {
		LOGGER.info("Running sequentially (baseline)...");
		tasks.forEach(Task::run);
		LOGGER.info("Finished processing tasks.");
	}

	/**
	 * parallelStream: paraleliza via ForkJoinPool.commonPool(). Use quando:
	 * - Trabalho é CPU-bound e puro (sem I/O bloqueante).
	 * - Coleção é grande e divisível bem (ArrayList, arrays).
	 * Evite para I/O ou em servidores: compartilha o common pool global do processo.
	 */
	@Test
	void shouldTestConcurrency() {
		LOGGER.info("Testing concurrency with parallel stream...");
		tasks.parallelStream()
			.forEach(Task::run);
		LOGGER.info("Finished processing tasks.");
	}

	/**
	 * Thread.ofVirtual() manual. Use quando:
	 * - Poucas tarefas pontuais I/O-bound e quer controle direto sobre cada Thread.
	 * - Não precisa da abstração ExecutorService (submit/Future/shutdown).
	 * Para fan-out em lote, prefira newVirtualThreadPerTaskExecutor ou StructuredTaskScope.
	 */
	@Test
	void shouldRunAllTasksInConcurrencyWithVirtualThreads() throws Exception {
		LOGGER.info("Testing concurrency with virtual threads...");
		Thread[] threads = new Thread[tasks.size()];

		for (int i = 0; i < tasks.size(); i++) {
			Task task = tasks.get(i);
			threads[i] = Thread.ofVirtual().start(task::run);
		}

		for (Thread thread : threads) {
			thread.join();
		}
		LOGGER.info("Finished processing tasks.");
	}

	/**
	 * Virtual threads + Semaphore. Use quando:
	 * - Virtual threads são baratas, mas o recurso externo não é (DB pool, API com rate limit).
	 * - Precisa limitar concorrência real sem limitar a quantidade de threads criadas.
	 */
	@Test
	void shouldRunAllTasksInConcurrencyWithVirtualThreadsAndMaxConcurrencyLimited() throws Exception {
		LOGGER.info("Testing concurrency with virtual threads...");
		Thread[] threads = new Thread[tasks.size()];
		Semaphore semaphore = new Semaphore(3); // Limita a 3 threads concorrentes

		for (int i = 0; i < tasks.size(); i++) {
			Task task = tasks.get(i);
			threads[i] = Thread.ofVirtual().start(() -> {
				try {
					semaphore.acquire();
					task.run();
				} catch (Exception e) {
					LOGGER.error(e.getMessage(), e);
				} finally {
					semaphore.release();
				}
			});
		}

		for (Thread thread : threads) {
			thread.join();
		}
		LOGGER.info("Finished processing tasks.");
	}

	/**
	 * Pool de threads de plataforma fixo. Use quando:
	 * - Trabalho é CPU-bound: dimensione ~= número de cores.
	 * - Precisa limitar paralelismo de forma rígida e previsível.
	 * Para I/O com muitas tarefas, virtual threads tendem a ser mais eficientes.
	 */
	@Test
	void shouldRunWithFixedPlatformThreadPool() throws Exception {
		LOGGER.info("Testing concurrency with fixed platform thread pool...");
		try (ExecutorService executor = Executors.newFixedThreadPool(3)) {
			List<Callable<Void>> jobs = tasks.stream()
					.map(task -> (Callable<Void>) () -> {
						task.run();
						return null;
					})
					.toList();
			executor.invokeAll(jobs);
		}
		LOGGER.info("Finished processing tasks.");
	}

	/**
	 * Virtual thread por tarefa via ExecutorService. Use quando:
	 * - Trabalho é I/O-bound com muitas tarefas concorrentes (milhares).
	 * - Quer a ergonomia de submit/Future sem se preocupar com dimensionar pool.
	 * Cada tarefa ganha sua própria virtual thread — sem fila, sem starvation.
	 */
	@Test
	void shouldRunWithVirtualThreadPerTaskExecutor() throws Exception {
		LOGGER.info("Testing concurrency with virtual-thread-per-task executor...");
		try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
			List<? extends Future<?>> futures = tasks.stream()
					.map(task -> executor.submit(task::run))
					.toList();
			for (Future<?> future : futures) {
				future.get();
			}
		}
		LOGGER.info("Finished processing tasks.");
	}

	/**
	 * CompletableFuture.allOf. Use quando:
	 * - Precisa compor resultados assíncronos (thenApply/thenCombine/thenCompose).
	 * - Quer agregar N futuros independentes e esperar todos.
	 * Para apenas fan-out/join simples sem composição, StructuredTaskScope é mais direto.
	 */
	@Test
	void shouldRunWithCompletableFuture() {
		LOGGER.info("Testing concurrency with CompletableFuture...");
		try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
			CompletableFuture<?>[] futures = tasks.stream()
					.map(task -> CompletableFuture.runAsync(task::run, executor))
					.toArray(CompletableFuture[]::new);
			CompletableFuture.allOf(futures).join();
		}
		LOGGER.info("Finished processing tasks.");
	}

	/**
	 * ForkJoinPool customizado + parallelStream. Use quando:
	 * - Quer paralelizar stream com tamanho de pool específico (não o common pool).
	 * - Precisa isolar workloads pesadas do resto do processo.
	 * Trabalho deve ser CPU-bound: bloqueio prolongado pode esgotar o pool.
	 */
	@Test
	void shouldRunWithCustomForkJoinPool() throws Exception {
		LOGGER.info("Testing concurrency with custom ForkJoinPool...");
		ForkJoinPool pool = new ForkJoinPool(3); // Limita a 3 threads concorrentes
		try {
			pool.submit(() -> tasks.parallelStream().forEach(Task::run)).get();
		} finally {
			pool.shutdown();
			pool.awaitTermination(1, TimeUnit.MINUTES);
		}
		LOGGER.info("Finished processing tasks.");
	}

	/**
	 * CountDownLatch. Use quando:
	 * - Precisa esperar N eventos únicos (não reutilizável após chegar a zero).
	 * - Não quer carregar um ExecutorService só para ter algo em que fazer join.
	 * Para barreira reutilizável use CyclicBarrier; para fases dinâmicas, Phaser.
	 */
	@Test
	void shouldCoordinateWithCountDownLatch() throws Exception {
		LOGGER.info("Testing concurrency with CountDownLatch...");
		CountDownLatch latch = new CountDownLatch(tasks.size());
		for (Task task : tasks) {
			Thread.ofVirtual().start(() -> {
				try {
					task.run();
				} finally {
					latch.countDown();
				}
			});
		}
		latch.await();
		LOGGER.info("Finished processing tasks.");
	}

	/**
	 * @Async do Spring. Use quando:
	 * - Quer delegar execução assíncrona de forma declarativa em beans gerenciados.
	 * - O executor (TaskExecutor) é configurado e injetado pelo contexto Spring.
	 * Só funciona via proxy: chamada interna na mesma classe é síncrona.
	 */
	@Test
	void shouldRunWithSpringAsync() {
		LOGGER.info("Testing concurrency with Spring @Async...");
		CompletableFuture<?>[] futures = tasks.stream()
				.map(asyncTaskService::runAsync)
				.toArray(CompletableFuture[]::new);
		CompletableFuture.allOf(futures).join();
		LOGGER.info("Finished processing tasks.");
	}

	/**
	 * StructuredTaskScope (Java 21+). Use quando:
	 * - Quer concorrência estruturada: falha em uma subtarefa cancela as irmãs automaticamente.
	 * - Precisa de cancelamento propagado e tratamento de erro previsível.
	 * Preferido hoje para fan-out/join simples sobre CompletableFuture manual.
	 */
	@Test
	void shouldRunWithStructuredTaskScope() throws Exception {
		LOGGER.info("Testing concurrency with StructuredTaskScope...");
		try (StructuredTaskScope<Void, Stream<StructuredTaskScope.Subtask<Void>>> scope = StructuredTaskScope.open(Joiner.<Void>allSuccessfulOrThrow())) {
			for (Task task : tasks) {
				scope.fork(() -> {
					task.run();
					return null;
				});
			}
			scope.join();
		}
		LOGGER.info("Finished processing tasks.");
	}

	/**
	 * ScopedValue + StructuredTaskScope. Use quando:
	 * - Precisa propagar contexto (requestId, tenant, user) para subtarefas.
	 * - Quer alternativa imutável e mais leve ao ThreadLocal, especialmente com virtual threads.
	 * ScopedValue é read-only dentro do escopo — não há "set" após where().call().
	 */
	@Test
	void shouldPropagateContextWithScopedValues() throws Exception {
		LOGGER.info("Testing ScopedValue propagation into StructuredTaskScope...");
		String correlationId = "req-" + UUID.randomUUID();
		ScopedValue.where(CORRELATION_ID, correlationId).call(() -> {
			try (StructuredTaskScope<Void, Stream<StructuredTaskScope.Subtask<Void>>> scope = StructuredTaskScope.open(Joiner.<Void>allSuccessfulOrThrow())) {
				for (Task task : tasks) {
					scope.fork(() -> {
						LOGGER.info("correlationId={} running task", CORRELATION_ID.get());
						task.run();
						return null;
					});
				}
				scope.join();
			}
			return null;
		});
		LOGGER.info("Finished processing tasks.");
	}

	/**
	 * BlockingQueue (produtor-consumidor). Use quando:
	 * - Precisa desacoplar geração de consumo com backpressure natural (fila limitada).
	 * - Quer controlar throughput variando o número de consumidores independentemente.
	 * Poison pill é o padrão clássico para sinalizar término sem estados extras.
	 */
	@Test
	void shouldRunWithBlockingQueueProducerConsumer() throws Exception {
		LOGGER.info("Testing concurrency with BlockingQueue (producer-consumer)...");
		BlockingQueue<Task> queue = new LinkedBlockingQueue<>();
		int consumerCount = 3;
		Task poison = new Task(-1);
		CountDownLatch done = new CountDownLatch(tasks.size());

		List<Thread> consumers = new ArrayList<>();
		for (int i = 0; i < consumerCount; i++) {
			consumers.add(Thread.ofVirtual().start(() -> {
				try {
					while (true) {
						Task t = queue.take();
						if (t == poison) {
							return;
						}
						try {
							t.run();
						} finally {
							done.countDown();
						}
					}
				} catch (InterruptedException e) {
					Thread.currentThread().interrupt();
				}
			}));
		}

		for (Task task : tasks) {
			queue.put(task);
		}
		done.await();

		for (int i = 0; i < consumerCount; i++) {
			queue.put(poison);
		}
		for (Thread consumer : consumers) {
			consumer.join();
		}
		LOGGER.info("Finished processing tasks.");
	}

	/**
	 * Estado compartilhado seguro. Escolha:
	 * - AtomicInteger/AtomicLong: contadores com baixa-média contenção (CAS loop).
	 * - LongAdder/LongAccumulator: alta contenção — shards internos reduzem disputa.
	 * - ConcurrentHashMap.merge/compute: agregação atômica por chave.
	 * Nunca use int/Integer compartilhado sem sincronização: atualizações se perdem.
	 */
	@Test
	void shouldShareStateSafelyWithAtomicsAndConcurrentMap() throws Exception {
		LOGGER.info("Testing shared state: int vs AtomicInteger/LongAdder/ConcurrentHashMap...");
		int threadCount = 16;
		int iterations = 10_000;
		int expected = threadCount * iterations;

		int[] unsafeCounter = {0};
		AtomicInteger atomic = new AtomicInteger();
		LongAdder adder = new LongAdder();
		ConcurrentHashMap<String, Integer> map = new ConcurrentHashMap<>();

		try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
			CountDownLatch start = new CountDownLatch(1);
			CountDownLatch done = new CountDownLatch(threadCount);
			for (int i = 0; i < threadCount; i++) {
				executor.submit(() -> {
					try {
						start.await();
						for (int j = 0; j < iterations; j++) {
							unsafeCounter[0]++;
							atomic.incrementAndGet();
							adder.increment();
							map.merge("hits", 1, Integer::sum);
						}
					} catch (InterruptedException e) {
						Thread.currentThread().interrupt();
					} finally {
						done.countDown();
					}
				});
			}
			start.countDown();
			done.await();
		}

		LOGGER.info("expected={}, unsafe={}, atomic={}, adder={}, map={}",
				expected, unsafeCounter[0], atomic.get(), adder.sum(), map.get("hits"));
		Assertions.assertEquals(expected, atomic.get());
		Assertions.assertEquals(expected, adder.sum());
		Assertions.assertEquals(expected, map.get("hits").intValue());
	}

	/**
	 * Future.get(timeout). Use quando:
	 * - Precisa desistir de uma tarefa isolada após um tempo limite.
	 * - Lembre de chamar cancel() depois: get() apenas desbloqueia o chamador, não aborta o trabalho.
	 */
	@Test
	void shouldTimeoutWithFutureGet() throws Exception {
		LOGGER.info("Testing timeout with Future.get(timeout)...");
		ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
		try {
			Future<?> future = executor.submit(() -> tasks.getFirst().run());
			Assertions.assertThrows(TimeoutException.class,
					() -> future.get(100, TimeUnit.MILLISECONDS));
			future.cancel(true);
		} finally {
			executor.shutdownNow();
			executor.awaitTermination(5, TimeUnit.SECONDS);
		}
	}

	/**
	 * CompletableFuture.orTimeout. Use quando:
	 * - Quer timeout declarativo integrado a uma cadeia de composição assíncrona.
	 * - Para fallback silencioso sem exceção, prefira completeOnTimeout(value, ...).
	 */
	@Test
	void shouldTimeoutWithCompletableFutureOrTimeout() throws Exception {
		LOGGER.info("Testing timeout with CompletableFuture.orTimeout...");
		ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
		try {
			CompletableFuture<Void> cf = CompletableFuture
					.runAsync(() -> tasks.getFirst().run(), executor)
					.orTimeout(100, TimeUnit.MILLISECONDS);
			CompletionException thrown = Assertions.assertThrows(CompletionException.class, cf::join);
			Assertions.assertInstanceOf(TimeoutException.class, thrown.getCause());
			LOGGER.info("orTimeout fired: {}", thrown.getCause().getClass().getSimpleName());
		} finally {
			executor.shutdownNow();
			executor.awaitTermination(5, TimeUnit.SECONDS);
		}
	}

	/**
	 * StructuredTaskScope.Config.withTimeout. Use quando:
	 * - Quer um deadline para todo o grupo de subtarefas de uma vez só.
	 * - Ao expirar, o scope cancela e interrompe todas as subtarefas em execução.
	 */
	@Test
	void shouldTimeoutWithStructuredTaskScopeDeadline() {
		LOGGER.info("Testing timeout with StructuredTaskScope.Config.withTimeout...");
		Assertions.assertThrows(Exception.class, () -> {
			try (StructuredTaskScope<Void, Stream<StructuredTaskScope.Subtask<Void>>> scope = StructuredTaskScope.open(
					Joiner.<Void>allSuccessfulOrThrow(),
					cfg -> cfg.withTimeout(Duration.ofMillis(200)))) {
				for (Task task : tasks) {
					scope.fork(() -> {
						task.run();
						return null;
					});
				}
				scope.join();
			}
		});
		LOGGER.info("Scope timed out as expected.");
	}

	/**
	 * thenCompose. Use quando:
	 * - Uma etapa assíncrona depende do resultado da anterior (encadeamento sequencial).
	 * - Evita CompletableFuture<CompletableFuture<T>>, que é o que thenApply retornaria.
	 */
	@Test
	void shouldComposeSequentiallyWithThenCompose() {
		LOGGER.info("Testing CompletableFuture.thenCompose (dependent stages)...");
		try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
			String result = CompletableFuture
					.supplyAsync(() -> {
						tasks.get(0).run();
						return "step1";
					}, executor)
					.thenCompose(prev -> CompletableFuture.supplyAsync(() -> {
						tasks.get(1).run();
						return prev + "->step2";
					}, executor))
					.join();
			LOGGER.info("thenCompose result: {}", result);
			Assertions.assertEquals("step1->step2", result);
		}
	}

	/**
	 * thenCombine. Use quando:
	 * - Dois futuros independentes rodam em paralelo e você precisa do resultado de ambos.
	 * - Para N futuros, use allOf e colete os resultados ao final.
	 */
	@Test
	void shouldCombineParallelResultsWithThenCombine() {
		LOGGER.info("Testing CompletableFuture.thenCombine (independent stages)...");
		try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
			CompletableFuture<Integer> a = CompletableFuture.supplyAsync(() -> {
				tasks.get(0).run();
				return 10;
			}, executor);
			CompletableFuture<Integer> b = CompletableFuture.supplyAsync(() -> {
				tasks.get(1).run();
				return 20;
			}, executor);
			int sum = a.thenCombine(b, Integer::sum).join();
			LOGGER.info("thenCombine result: {}", sum);
			Assertions.assertEquals(30, sum);
		}
	}

	/**
	 * exceptionally vs handle. Use:
	 * - exceptionally quando só precisa reagir ao erro (mantém o mesmo tipo de retorno).
	 * - handle quando precisa transformar tanto o caminho de sucesso quanto o de falha.
	 */
	@Test
	void shouldRecoverWithExceptionallyAndHandle() {
		LOGGER.info("Testing CompletableFuture.exceptionally and handle...");
		try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
			String recovered = CompletableFuture
					.<String>supplyAsync(() -> {
						throw new IllegalStateException("boom");
					}, executor)
					.exceptionally(ex -> "fallback:" + ex.getMessage())
					.join();
			LOGGER.info("exceptionally result: {}", recovered);
			Assertions.assertTrue(recovered.startsWith("fallback:"));

			String handled = CompletableFuture
					.<String>supplyAsync(() -> {
						throw new IllegalStateException("boom");
					}, executor)
					.handle((value, ex) -> ex != null ? "handled:" + ex.getMessage() : value)
					.join();
			LOGGER.info("handle result: {}", handled);
			Assertions.assertTrue(handled.startsWith("handled:"));
		}
	}

}
