# Mappatura TLA+ → Temporal.io

## Panoramica

Questo documento descrive come le proprietà verificate nel modello TLA+ corrispondono
alle configurazioni concrete di Temporal.io nel codice Kotlin/Spring Boot.

---

## 1. Stati della Pipeline

### TLA+ Model
```tla
PipelineStates == {"idle", "running", "failed", "compensating", "completed", "compensated"}
```

### Mappatura Temporal
| TLA+ State | Temporal Concept | Kotlin Implementation |
|------------|------------------|----------------------|
| `idle` | Workflow non avviato | `WorkflowClient.start()` non chiamato |
| `running` | Workflow in esecuzione | `WorkflowExecutionStatus.RUNNING` |
| `failed` | Activity fallita, pre-compensazione | `ActivityFailure` catturata nel workflow |
| `compensating` | Saga rollback in corso | `saga.compensate()` in esecuzione |
| `completed` | Workflow terminato con successo | `WorkflowExecutionStatus.COMPLETED` |
| `compensated` | Saga rollback completato | Context con `compensationRequired = true` |

---

## 2. Invarianti di Safety → Temporal Config

### INV1: TypeInvariant
**Garantisce**: Gli stati sono sempre validi

**Temporal mapping**:
```kotlin
// Temporal garantisce type safety attraverso le interfacce
@WorkflowInterface
interface GeoWorkflow {
    @WorkflowMethod
    fun processPipeline(csvContent: String): GeoPipelineContext
}
```

### INV2: CompletedMeansAllStagesSucceeded
**Garantisce**: Se `completed`, tutti gli stage hanno avuto successo

**Temporal mapping**:
```kotlin
// Nel GeoWorkflowImpl.kt - il workflow raggiunge il return
// solo se tutte le activities completano senza eccezioni
return context  // Solo raggiungibile se tutti gli stage OK
```

### INV3: FailedStageIsMarked
**Garantisce**: Uno stage fallito è correttamente marcato

**Temporal mapping**:
```kotlin
context.markStageFailed(
    stageName = extractFailedStage(e),
    error = errorMessage
)
```

### INV5: CompensatingRequiresFailure
**Garantisce**: La compensazione avviene solo dopo un fallimento

**Temporal mapping**:
```kotlin
} catch (e: ActivityFailure) {
    // Solo qui si entra in compensazione
    saga.compensate()
}
```

### INV6: CompletedContextIsValid
**Garantisce**: Se completato, il context è consistente

**Temporal mapping**:
```kotlin
// Ogni activity aggiorna il context
context.state.parsed = true
context.markStageCompleted(STAGE_PARSING)
```

---

## 3. Retry Policy → MAX_RETRIES

### TLA+ Model
```tla
CONSTANT MAX_RETRIES = 2

StageFailRecoverable ==
    /\ stageRetries[CurrentStageName] < MAX_RETRIES
    /\ stageRetries' = [stageRetries EXCEPT ![CurrentStageName] = @ + 1]
```

### Temporal mapping
```kotlin
// In TemporalConfig.kt / GeoWorkflowImpl.kt
val activityOptions = ActivityOptions.newBuilder()
    .setRetryOptions(
        RetryOptions.newBuilder()
            .setMaximumAttempts(3)  // = MAX_RETRIES + 1
            .setInitialInterval(Duration.ofSeconds(1))
            .setBackoffCoefficient(2.0)
            .build()
    )
    .build()
```

| TLA+ | Temporal |
|------|----------|
| `MAX_RETRIES = 2` | `setMaximumAttempts(3)` |
| `stageRetries[s] + 1` | Automatic retry by Temporal |
| `fail_recoverable` | `ApplicationFailure` (retryable) |
| `fail_nonrecoverable` | `ApplicationFailure.newNonRetryableFailure()` |

---

## 4. Saga Compensation → LIFO Stack

### TLA+ Model
```tla
\* LIFO: aggiungi in testa
compensationStack' = <<CurrentStageName>> \o compensationStack

\* Compensazione in ordine inverso
CompensateStage ==
    LET stageToCompensate == Head(compensationStack)
    IN compensationStack' = Tail(compensationStack)
```

### Temporal mapping
```kotlin
// Nel GeoWorkflowImpl.kt
val saga = Saga(sagaOptions)

// Registra compensazione PRIMA dell'activity
saga.addCompensation { activities.compensateParsing(context) }
context = activities.parseCsv(context)

saga.addCompensation { activities.compensateEnrichment(context) }
context = activities.enrichData(context)

// ...

// La compensazione avviene in ordine LIFO automaticamente
saga.compensate()
```

**Configurazione Saga**:
```kotlin
val sagaOptions = Saga.Options.Builder()
    .setParallelCompensation(false)  // Garantisce ordine LIFO
    .setContinueWithError(true)       // Continua anche se una compensazione fallisce
    .build()
```

---

## 5. Proprietà di Liveness → Temporal Guarantees

### LIVE1: EventuallyTerminates
**TLA+**: `<>(pipelineState \in {"completed", "compensated"})`

**Temporal garantisce**:
- `WorkflowExecutionTimeout` - timeout globale del workflow
- `RunTimeout` - timeout per singola esecuzione
- Durable execution - il workflow riprende dopo crash

```kotlin
WorkflowOptions.newBuilder()
    .setWorkflowExecutionTimeout(Duration.ofHours(24))
    .build()
```

### LIVE2: NoInfiniteRunning
**TLA+**: `[](running => <>(not running))`

**Temporal garantisce**:
- `StartToCloseTimeout` per ogni activity
- Automatic retries con backoff

```kotlin
ActivityOptions.newBuilder()
    .setStartToCloseTimeout(Duration.ofMinutes(5))
    .build()
```

### LIVE3: FailureLeadsToCompensation
**TLA+**: `[](failed => <>(compensated))`

**Temporal garantisce**:
- Il blocco `catch` nel workflow esegue sempre `saga.compensate()`
- Temporal riprende il workflow dopo crash

### LIVE4: CompensationCompletes
**TLA+**: `[](compensating => <>(compensated))`

**Temporal garantisce**:
- Compensation activities hanno loro retry policy
- `setContinueWithError(true)` assicura che tutte le compensazioni vengano tentate

---

## 6. Stage Outcomes → Activity Results

### TLA+ Model
```tla
StageOutcomes == {"success", "skip", "fail_recoverable", "fail_nonrecoverable"}
```

### Temporal mapping

| TLA+ Outcome | Temporal/Kotlin |
|--------------|-----------------|
| `success` | Activity ritorna normalmente |
| `skip` | Activity ritorna con flag `skipped = true` nel context |
| `fail_recoverable` | `throw ApplicationFailure("...")` |
| `fail_nonrecoverable` | `throw ApplicationFailure.newNonRetryableFailure("...")` |

```kotlin
// In GeoActivitiesImpl.kt

// Success
return context

// Skip (conditional logic)
if (shouldSkip) {
    context.markStageSkipped(STAGE_NAME)
    return context
}

// Fail recoverable (will retry)
throw ValidationException("Dati invalidi")

// Fail non-recoverable (no retry)
throw ApplicationFailure.newNonRetryableFailure(
    "Errore critico irreversibile",
    "CRITICAL_ERROR"
)
```

---

## 7. Errori che TLC può trovare (che Unit Test non vedrebbero)

### 7.1 Race Condition nella Compensazione
**TLC trova**: Violazione di `LIFOCompensationOrder` se la compensazione
non rispetta l'ordine inverso.

**Unit test non lo vede** perché testa un singolo path deterministico.

### 7.2 Deadlock per Missing Handler
**TLC trova**: Violazione di `NoDeadlock` se esiste una combinazione di
stati dove nessuna azione è possibile.

```
Error: Deadlock reached in state:
  pipelineState = "failed"
  compensationStack = <<>>
  [nessuna transizione abilitata]
```

**Fix nel codice**: Aggiungere `FailWithoutCompensation` action.

### 7.3 Context Inconsistente dopo Compensazione
**TLC trova**: Violazione di `CompensatedContextIsReset` se il rollback
del context è incompleto.

```tla
\* Bug: dimenticato di resettare context.enriched
CompensateStage ==
    CASE stageToCompensate = "Enrich" -> context  \* BUG: manca reset!
```

### 7.4 Starvation (Liveness Violation)
**TLC trova**: Violazione di `NoStuckStage` se uno stage può restare
bloccato indefinitamente in "running".

**Scenario**: Retry infiniti senza backoff che saturano il sistema.

### 7.5 Invariant Violation per Skip + Compensation
**TLC trova**: Se uno stage skipped viene erroneamente aggiunto al
compensation stack, violando `SkippedNotInCompensationStack`.

---

## 8. Come eseguire la verifica

### Installazione TLA+ Toolbox
```bash
# Download da: https://github.com/tlaplus/tlaplus/releases
# Oppure usa VS Code extension "TLA+"
```

### Esecuzione TLC
```bash
# Model checking completo
java -jar tla2tools.jar -config Pipeline.cfg Pipeline.tla

# Test veloce (3 stage)
java -jar tla2tools.jar -config Pipeline_Small.cfg Pipeline.tla

# Con più workers per parallelismo
java -jar tla2tools.jar -workers 4 -config Pipeline.cfg Pipeline.tla
```

### Output atteso
```
TLC2 Version 2.18 of Day Month 20XX
Running breadth-first search...
Computed initial state...
Checking temporal properties...

Model checking completed. No error has been found.
  Estimates of the probability that TLC did not check all reachable states
  because two distinct states have the same fingerprint:
  ...

State statistics:
  Distinct states found:          12847
  States left on queue:           0
```

---

## 9. Conclusioni

La verifica TLA+ fornisce garanzie formali che:

1. **Safety**: Il sistema non può mai entrare in uno stato invalido
2. **Liveness**: Il sistema progredisce sempre verso uno stato terminale
3. **Saga Correctness**: La compensazione avviene correttamente in ordine LIFO

Questi sono aspetti che i normali unit test non possono verificare perché:
- Esplorano solo path specifici (non tutti i possibili interleaving)
- Non verificano proprietà temporali (eventually, always)
- Non trovano race condition o deadlock nascosti
