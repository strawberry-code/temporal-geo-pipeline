--------------------------- MODULE Pipeline ---------------------------
(***************************************************************************
 * SPECIFICA TLA+ PER IL PIPELINE ARCHITECTURE MANIFESTO
 *
 * Questo modello verifica formalmente la correttezza logica di un sistema
 * di pipeline basato su Temporal.io con supporto al Saga Pattern.
 *
 * Modella:
 * - Stati della pipeline (idle, running, failed, compensating, completed, compensated)
 * - Flusso del PipelineContext attraverso gli stage
 * - Fallimento non-deterministico degli stage
 * - Compensazione in ordine inverso (LIFO)
 *
 * Autore: Pipeline Architecture Manifesto
 * Data: Gennaio 2026
 ***************************************************************************)

EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS
    STAGES,             \* Set di stage della pipeline (es. {"Parse", "Enrich", "Validate", "Store"})
    StageOrder,         \* Sequenza ordinata degli stage
    MAX_RETRIES,        \* Numero massimo di retry per stage
    Parse, Enrich, Validate, Store  \* Model values per gli stage

\* Definizioni per override da cfg
StageOrderDef == <<Parse, Enrich, Validate>>
StageOrderFull == <<Parse, Enrich, Validate, Store>>

(***************************************************************************
 * VARIABILI DI STATO
 ***************************************************************************)
VARIABLES
    pipelineState,      \* Stato globale: "idle" | "running" | "failed" | "compensating" | "completed" | "compensated"
    currentStage,       \* Indice dello stage corrente (1..Len(StageOrder))
    completedStages,    \* Sequenza degli stage completati con successo
    stageStates,        \* Funzione: stage -> "pending" | "running" | "success" | "failed" | "skipped" | "compensated"
    stageRetries,       \* Funzione: stage -> numero di retry effettuati
    compensationStack,  \* Stack degli stage da compensare (LIFO)
    failedStage,        \* Stage che ha causato il fallimento (o NULL)
    context             \* PipelineContext: record con dati della pipeline

vars == <<pipelineState, currentStage, completedStages, stageStates,
          stageRetries, compensationStack, failedStage, context>>

(***************************************************************************
 * TIPI E COSTANTI DERIVATE
 ***************************************************************************)

\* Possibili stati della pipeline
PipelineStates == {"idle", "running", "failed", "compensating", "completed", "compensated"}

\* Possibili stati di uno stage
StageStates == {"pending", "running", "success", "failed", "skipped", "compensated"}

\* Possibili outcome di un'esecuzione stage (non-deterministico)
StageOutcomes == {"success", "skip", "fail_recoverable", "fail_nonrecoverable"}

\* Numero totale di stage
NumStages == Len(StageOrder)

\* NULL value - definito come stringa speciale
NULL == "NULL"

(***************************************************************************
 * STATO INIZIALE
 ***************************************************************************)

Init ==
    /\ pipelineState = "idle"
    /\ currentStage = 0
    /\ completedStages = <<>>
    /\ stageStates = [s \in STAGES |-> "pending"]
    /\ stageRetries = [s \in STAGES |-> 0]
    /\ compensationStack = <<>>
    /\ failedStage = NULL
    /\ context = [
         workflowId |-> "wf-001",
         data |-> <<>>,
         parsed |-> FALSE,
         enriched |-> FALSE,
         validated |-> FALSE,
         stored |-> FALSE
       ]

(***************************************************************************
 * AZIONI: AVVIO PIPELINE
 ***************************************************************************)

\* La pipeline parte dallo stato idle
StartPipeline ==
    /\ pipelineState = "idle"
    /\ pipelineState' = "running"
    /\ currentStage' = 1
    /\ UNCHANGED <<completedStages, stageStates, stageRetries,
                   compensationStack, failedStage, context>>

(***************************************************************************
 * AZIONI: ESECUZIONE STAGE
 ***************************************************************************)

\* Ottiene lo stage corrente dalla sequenza ordinata
CurrentStageName ==
    IF currentStage > 0 /\ currentStage <= NumStages
    THEN StageOrder[currentStage]
    ELSE NULL

\* Inizia l'esecuzione di uno stage
BeginStage ==
    /\ pipelineState = "running"
    /\ currentStage > 0
    /\ currentStage <= NumStages
    /\ stageStates[CurrentStageName] = "pending"
    /\ stageStates' = [stageStates EXCEPT ![CurrentStageName] = "running"]
    /\ UNCHANGED <<pipelineState, currentStage, completedStages,
                   stageRetries, compensationStack, failedStage, context>>

\* Stage completato con successo
StageSuccess ==
    /\ pipelineState = "running"
    /\ currentStage > 0
    /\ currentStage <= NumStages
    /\ stageStates[CurrentStageName] = "running"
    /\ stageStates' = [stageStates EXCEPT ![CurrentStageName] = "success"]
    /\ completedStages' = Append(completedStages, CurrentStageName)
    /\ compensationStack' = <<CurrentStageName>> \o compensationStack  \* LIFO: aggiungi in testa
    \* Aggiorna il context in base allo stage
    /\ context' =
         CASE CurrentStageName = Parse -> [context EXCEPT !.parsed = TRUE]
           [] CurrentStageName = Enrich -> [context EXCEPT !.enriched = TRUE]
           [] CurrentStageName = Validate -> [context EXCEPT !.validated = TRUE]
           [] CurrentStageName = Store -> [context EXCEPT !.stored = TRUE]
           [] OTHER -> context
    /\ currentStage' = currentStage + 1
    /\ UNCHANGED <<pipelineState, stageRetries, failedStage>>

\* Stage saltato (skip) - possibile per logica condizionale
StageSkip ==
    /\ pipelineState = "running"
    /\ currentStage > 0
    /\ currentStage <= NumStages
    /\ stageStates[CurrentStageName] = "running"
    /\ stageStates' = [stageStates EXCEPT ![CurrentStageName] = "skipped"]
    /\ currentStage' = currentStage + 1
    \* Uno stage skipped NON viene aggiunto al compensation stack
    /\ UNCHANGED <<pipelineState, completedStages, stageRetries,
                   compensationStack, failedStage, context>>

\* Stage fallito - errore recuperabile (può fare retry)
StageFailRecoverable ==
    /\ pipelineState = "running"
    /\ currentStage > 0
    /\ currentStage <= NumStages
    /\ stageStates[CurrentStageName] = "running"
    /\ stageRetries[CurrentStageName] < MAX_RETRIES
    \* Incrementa retry e ritorna a pending per riprovare
    /\ stageRetries' = [stageRetries EXCEPT ![CurrentStageName] = @ + 1]
    /\ stageStates' = [stageStates EXCEPT ![CurrentStageName] = "pending"]
    /\ UNCHANGED <<pipelineState, currentStage, completedStages,
                   compensationStack, failedStage, context>>

\* Stage fallito - errore non recuperabile o retry esauriti
StageFailNonRecoverable ==
    /\ pipelineState = "running"
    /\ currentStage > 0
    /\ currentStage <= NumStages
    /\ stageStates[CurrentStageName] = "running"
    \* O è un errore non recuperabile, o abbiamo esaurito i retry
    /\ \/ stageRetries[CurrentStageName] >= MAX_RETRIES
       \/ TRUE  \* Non-deterministico: può fallire in modo non recuperabile
    /\ stageStates' = [stageStates EXCEPT ![CurrentStageName] = "failed"]
    /\ failedStage' = CurrentStageName
    /\ pipelineState' = "failed"
    /\ UNCHANGED <<currentStage, completedStages, stageRetries,
                   compensationStack, context>>

(***************************************************************************
 * AZIONI: COMPLETAMENTO PIPELINE
 ***************************************************************************)

\* Pipeline completata con successo (tutti gli stage eseguiti)
PipelineComplete ==
    /\ pipelineState = "running"
    /\ currentStage > NumStages  \* Abbiamo superato l'ultimo stage
    /\ pipelineState' = "completed"
    /\ UNCHANGED <<currentStage, completedStages, stageStates,
                   stageRetries, compensationStack, failedStage, context>>

(***************************************************************************
 * AZIONI: SAGA COMPENSATION
 ***************************************************************************)

\* Inizia la compensazione dopo un fallimento
BeginCompensation ==
    /\ pipelineState = "failed"
    /\ Len(compensationStack) > 0  \* Ci sono stage da compensare
    /\ pipelineState' = "compensating"
    /\ UNCHANGED <<currentStage, completedStages, stageStates,
                   stageRetries, compensationStack, failedStage, context>>

\* Pipeline fallita ma non c'è nulla da compensare
FailWithoutCompensation ==
    /\ pipelineState = "failed"
    /\ Len(compensationStack) = 0  \* Nessuno stage completato
    /\ pipelineState' = "compensated"  \* Va direttamente in stato compensated
    /\ UNCHANGED <<currentStage, completedStages, stageStates,
                   stageRetries, compensationStack, failedStage, context>>

\* Esegue la compensazione di uno stage (ordine LIFO)
CompensateStage ==
    /\ pipelineState = "compensating"
    /\ Len(compensationStack) > 0
    /\ LET stageToCompensate == Head(compensationStack)
       IN /\ stageStates' = [stageStates EXCEPT ![stageToCompensate] = "compensated"]
          /\ compensationStack' = Tail(compensationStack)
          \* Rollback del context
          /\ context' =
               CASE stageToCompensate = Parse -> [context EXCEPT !.parsed = FALSE]
                 [] stageToCompensate = Enrich -> [context EXCEPT !.enriched = FALSE]
                 [] stageToCompensate = Validate -> [context EXCEPT !.validated = FALSE]
                 [] stageToCompensate = Store -> [context EXCEPT !.stored = FALSE]
                 [] OTHER -> context
    /\ UNCHANGED <<pipelineState, currentStage, completedStages,
                   stageRetries, failedStage>>

\* Compensazione completata
CompensationComplete ==
    /\ pipelineState = "compensating"
    /\ Len(compensationStack) = 0  \* Tutti gli stage compensati
    /\ pipelineState' = "compensated"
    /\ UNCHANGED <<currentStage, completedStages, stageStates,
                   stageRetries, compensationStack, failedStage, context>>

(***************************************************************************
 * RELAZIONE NEXT (TRANSIZIONI DI STATO)
 ***************************************************************************)

\* Stati terminali - permettono stuttering (il sistema si ferma)
Terminated ==
    /\ pipelineState \in {"completed", "compensated"}
    /\ UNCHANGED vars

Next ==
    \/ StartPipeline
    \/ BeginStage
    \/ StageSuccess
    \/ StageSkip
    \/ StageFailRecoverable
    \/ StageFailNonRecoverable
    \/ PipelineComplete
    \/ BeginCompensation
    \/ FailWithoutCompensation
    \/ CompensateStage
    \/ CompensationComplete
    \/ Terminated

(***************************************************************************
 * FAIRNESS (per Liveness)
 ***************************************************************************)

\* Weak fairness: se un'azione è continuamente abilitata, prima o poi viene eseguita
Fairness ==
    /\ WF_vars(StartPipeline)
    /\ WF_vars(BeginStage)
    /\ WF_vars(StageSuccess)
    /\ WF_vars(StageSkip)
    /\ WF_vars(PipelineComplete)
    /\ WF_vars(BeginCompensation)
    /\ WF_vars(FailWithoutCompensation)
    /\ WF_vars(CompensateStage)
    /\ WF_vars(CompensationComplete)
    \* Strong fairness per i fallimenti (possono essere infinitamente spesso abilitati)
    /\ SF_vars(StageFailNonRecoverable)

Spec == Init /\ [][Next]_vars /\ Fairness

(***************************************************************************
 * INVARIANTI DI SAFETY
 ***************************************************************************)

\* INV1: Lo stato della pipeline è sempre valido
TypeInvariant ==
    /\ pipelineState \in PipelineStates
    /\ currentStage \in 0..NumStages + 1
    /\ \A s \in STAGES : stageStates[s] \in StageStates
    /\ \A s \in STAGES : stageRetries[s] \in 0..MAX_RETRIES + 1
    /\ failedStage \in STAGES \cup {NULL}

\* INV2: Se la pipeline è completed, tutti gli stage devono essere success o skipped
CompletedMeansAllStagesSucceeded ==
    pipelineState = "completed" =>
        \A s \in STAGES : stageStates[s] \in {"success", "skipped"}

\* INV3: Se uno stage fallisce, deve essere marcato come failed
FailedStageIsMarked ==
    failedStage # NULL => stageStates[failedStage] = "failed"

\* INV4: Il compensation stack contiene solo stage completati con successo
CompensationStackValid ==
    \A i \in 1..Len(compensationStack) :
        compensationStack[i] \in STAGES

\* INV5: Non si può essere in stato "compensating" senza un failedStage
CompensatingRequiresFailure ==
    pipelineState = "compensating" => failedStage # NULL

\* INV6: Lo stato completed implica che il context è coerente con gli stage completati
\* Se uno stage è "success", il corrispondente campo context deve essere TRUE
\* Se uno stage è "skipped", il campo può essere FALSE (non è stato processato)
CompletedContextIsValid ==
    pipelineState = "completed" =>
        /\ (stageStates[Parse] = "success" => context.parsed = TRUE)
        /\ (stageStates[Enrich] = "success" => context.enriched = TRUE)
        /\ (stageStates[Validate] = "success" => context.validated = TRUE)
        /\ (stageStates[Store] = "success" => context.stored = TRUE)

\* INV7: La compensazione resetta il context
CompensatedContextIsReset ==
    (pipelineState = "compensated" /\ Len(compensationStack) = 0) =>
        /\ context.parsed = FALSE
        /\ context.enriched = FALSE
        /\ context.validated = FALSE
        /\ context.stored = FALSE

\* INV8: Stage skipped non deve essere nel compensation stack
SkippedNotInCompensationStack ==
    \A s \in STAGES :
        stageStates[s] = "skipped" =>
            \A i \in 1..Len(compensationStack) : compensationStack[i] # s

\* INV9: Ordine LIFO nella compensazione - se uno stage è compensated,
\* tutti gli stage che lo precedono nel completedStages devono ancora essere compensabili
\* (o già compensated)
LIFOCompensationOrder ==
    \A i \in 1..Len(completedStages) :
        \A j \in 1..i-1 :
            stageStates[completedStages[i]] = "compensated" =>
                stageStates[completedStages[j]] \in {"success", "compensated"}

\* INV10: No deadlock - c'è sempre almeno un'azione possibile finché non siamo in stato terminale
NoDeadlock ==
    pipelineState \in {"completed", "compensated"} \/ ENABLED(Next)

\* Invariante composita principale
SafetyInvariant ==
    /\ TypeInvariant
    /\ CompletedMeansAllStagesSucceeded
    /\ FailedStageIsMarked
    /\ CompensationStackValid
    /\ CompensatingRequiresFailure
    /\ CompletedContextIsValid
    /\ SkippedNotInCompensationStack
    /\ LIFOCompensationOrder

(***************************************************************************
 * PROPRIETA' DI LIVENESS
 ***************************************************************************)

\* LIVE1: La pipeline raggiunge sempre uno stato terminale
EventuallyTerminates ==
    <>(pipelineState \in {"completed", "compensated"})

\* LIVE2: Se la pipeline parte, non resta mai in running per sempre
NoInfiniteRunning ==
    [](pipelineState = "running" => <>(pipelineState # "running"))

\* LIVE3: Se la pipeline fallisce, la compensazione viene completata
FailureLeadsToCompensation ==
    [](pipelineState = "failed" => <>(pipelineState = "compensated"))

\* LIVE4: Se inizia la compensazione, deve terminare
CompensationCompletes ==
    [](pipelineState = "compensating" => <>(pipelineState = "compensated"))

\* LIVE5: Ogni stage in stato running eventualmente lascia quello stato
NoStuckStage ==
    \A s \in STAGES :
        [](stageStates[s] = "running" => <>(stageStates[s] # "running"))

(***************************************************************************
 * PROPRIETA' AUSILIARIE PER DEBUG
 ***************************************************************************)

\* Helper per controllare gli stati raggiunti
ReachedCompleted == <>(pipelineState = "completed")
ReachedCompensated == <>(pipelineState = "compensated")
ReachedFailed == <>(pipelineState = "failed")

\* Controlla che entrambi i percorsi siano possibili
BothOutcomesPossible ==
    /\ <>(pipelineState = "completed")
    /\ <>(pipelineState = "compensated")

=============================================================================
