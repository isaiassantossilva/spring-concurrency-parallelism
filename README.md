# spring-concurrency-parallelism

Projeto de estudo que compara diferentes estratégias de **concorrência** e **paralelismo** em Java moderno e Spring Boot. Cada teste em `SpringConcurrencyParallelismApplicationTests` demonstra uma abordagem distinta, com um comentário explicando quando usá-la e quando evitá-la.

## Stack

- **Java 25** (com `--enable-preview`)
- **Spring Boot 4.0.5** (`spring-boot-starter-webmvc`, `@EnableAsync`)
- **Gradle Kotlin DSL** (`build.gradle.kts`)
- **JUnit 5**

## Estrutura

```
src/
├── main/java/com/santos/spring_concurrency_parallelism/
│   ├── SpringConcurrencyParallelismApplication.java  # @SpringBootApplication + @EnableAsync
│   ├── AsyncTaskService.java                         # exemplo de @Async
│   ├── Task.java                                     # tarefa simulada (log + sleep)
│   └── ThreadUtils.java                              # sleep helper
└── test/java/com/santos/spring_concurrency_parallelism/
    └── SpringConcurrencyParallelismApplicationTests.java  # catálogo de padrões
```

## Padrões demonstrados

Cada método de teste ilustra um padrão com trade-offs comentados no Javadoc:

### Execução e threading
- **Baseline sequencial** — referência para comparação.
- **`parallelStream`** — ForkJoinPool common, CPU-bound.
- **Virtual threads manuais** (`Thread.ofVirtual()`) — controle direto.
- **Virtual threads + `Semaphore`** — limita concorrência real (pool externo, rate limit).
- **`Executors.newFixedThreadPool`** — pool de plataforma fixo, CPU-bound.
- **`Executors.newVirtualThreadPerTaskExecutor`** — I/O-bound em escala.
- **`ForkJoinPool` customizado** — isolar workload do common pool.
- **`@Async` do Spring** — execução assíncrona declarativa via bean.

### Concorrência estruturada (Java 21+)
- **`StructuredTaskScope`** — fan-out/join com cancelamento propagado.
- **`ScopedValue` + `StructuredTaskScope`** — propagação de contexto (correlation-id) como alternativa a `ThreadLocal`.
- **`StructuredTaskScope.Config.withTimeout`** — deadline para o grupo.

### Coordenação
- **`CountDownLatch`** — barreira de terminação única.
- **`BlockingQueue` produtor-consumidor** — desacoplamento com backpressure e *poison pill*.

### Estado compartilhado seguro
- `AtomicInteger` vs `LongAdder` vs `ConcurrentHashMap.merge` — comparação com contador inseguro (`int[]`).

### Composição assíncrona (`CompletableFuture`)
- `allOf` — agregação de N futuros independentes.
- `thenCompose` — encadeamento dependente.
- `thenCombine` — combinação paralela de dois futuros.
- `exceptionally` / `handle` — recuperação de erros.
- `orTimeout` — timeout declarativo.

### Timeouts
- `Future.get(timeout, unit)` — timeout pontual (lembrar `cancel()`).
- `CompletableFuture.orTimeout` — timeout encadeável.
- `StructuredTaskScope` com `withTimeout` — deadline de grupo.

## Como rodar

Pré-requisitos: JDK 25 disponível (o toolchain do Gradle baixa se necessário).

```bash
# Rodar a aplicação
./gradlew bootRun

# Rodar todos os testes (cada teste demonstra um padrão)
./gradlew test

# Rodar um teste específico
./gradlew test --tests "*shouldRunWithStructuredTaskScope*"
```

Flags `--enable-preview` já estão configuradas em `build.gradle.kts` para compilação, testes e `JavaExec`.

## Observações

- O nome de pacote usa `spring_concurrency_parallelism` (underscore) porque `spring-concurrency-parallelism` não é um identificador Java válido — ver `HELP.md`.
- As tarefas dormem por alguns segundos (`ThreadUtils.sleep`) para tornar o efeito de paralelização observável nos logs.
