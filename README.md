# Temporal Geo Pipeline with TLA+ Verification

A production-grade pipeline system built with **Kotlin + Spring Boot + Temporal.io**, featuring **formal verification with TLA+** to guarantee correctness of the Saga compensation pattern.

## What This Does

1. **REST API** accepts CSV files with geographic coordinates
2. **Temporal Workflow** orchestrates 4 atomic stages: Parse → Enrich → Validate → Store
3. **Saga Pattern** handles failures with automatic LIFO compensation
4. **TLA+ Specs** formally verify the design is deadlock-free and compensation-correct

## Quick Start

```bash
# Start Temporal server
docker-compose up -d

# Run the application
./gradlew bootRun

# Test the pipeline
curl -X POST -F "file=@data_input.csv" http://localhost:8081/api/pipeline/start/sync
```

**Temporal UI**: http://localhost:8088 — monitor workflows, view execution history, and inspect activity details.

## Architecture

```
CSV Input → [Parse] → [Enrich] → [Validate] → [Store] → Result
                ↓          ↓           ↓          ↓
           Compensate ← Compensate ← Compensate ← Compensate (on failure)
```

Each stage updates a `GeoPipelineContext` that flows through the pipeline. On failure, Temporal's Saga executes compensations in reverse order (LIFO).

## Project Structure

```
├── src/main/kotlin/com/example/geopipeline/
│   ├── workflow/        # GeoWorkflow with Saga Pattern
│   ├── activity/        # 4 stages + 4 compensation activities
│   ├── context/         # GeoPipelineContext POJO
│   ├── controller/      # REST API endpoints
│   └── config/          # Temporal worker configuration
├── tla-specs/
│   ├── Pipeline.tla     # Formal specification
│   ├── Pipeline.cfg     # TLC config (4 stages, 2 retries)
│   └── PipelineBuggy.tla # Buggy version for demonstration
└── docker-compose.yml   # Temporal server
```

## TLA+ Verification

The `tla-specs/` directory contains formal specifications that verify:

**Safety Properties (Invariants):**
- Pipeline always reaches a terminal state (`completed` or `compensated`)
- Compensation executes in correct LIFO order
- Context is consistent with pipeline state
- Skipped stages are never compensated

**Liveness Properties:**
- No deadlocks (system always progresses)
- Every failure leads to complete compensation
- No stage remains stuck indefinitely

### Run Model Checker

```bash
cd tla-specs

# Download TLC (first time only)
curl -L -o tla2tools.jar https://github.com/tlaplus/tlaplus/releases/download/v1.8.0/tla2tools.jar

# Verify the model (4 stages, 2 retries = 7,447 states)
java -jar tla2tools.jar -config Pipeline.cfg Pipeline.tla

# Run buggy model to see TLC find design errors
java -jar tla2tools.jar -config PipelineBuggy.cfg PipelineBuggy.tla
```

### Bugs Found by TLA+ (Not Unit Tests)

| Bug | Description | States to Find |
|-----|-------------|----------------|
| #1 | Skipped stage added to compensation stack | 4 |
| #2 | `context.enriched` not reset during compensation | 12 |

These bugs are **invisible to unit tests** because they require specific execution paths that are unlikely to be tested manually. TLA+ explores **all possible states** automatically.

## API Endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| POST | `/api/pipeline/start` | Start pipeline async |
| POST | `/api/pipeline/start/sync` | Start pipeline and wait for result |
| GET | `/api/pipeline/status/{id}` | Get workflow status |

## Configuration

`application.yml`:
```yaml
temporal:
  service-address: localhost:7233
  namespace: default
  task-queue: geo-pipeline-queue
```

## Tech Stack

- **Kotlin 1.9** + **Spring Boot 3.2**
- **Temporal.io 1.22** (workflow orchestration)
- **TLA+ / TLC** (formal verification)
- **OpenCSV** (CSV parsing)

## License

MIT
