--------------------------- MODULE PipelineBuggy ---------------------------
(***************************************************************************
 * VERSIONE CON BUG INTENZIONALI
 *
 * Questo modulo mostra come TLC può trovare errori di design che i
 * normali Unit Test non vedrebbero.
 *
 * BUG #1: Stage skipped viene aggiunto al compensation stack
 * BUG #2: Compensazione non resetta context.enriched
 *
 * Esegui con: java -jar tla2tools.jar -config PipelineBuggy.cfg PipelineBuggy.tla
 ***************************************************************************)

EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS
    STAGES,
    StageOrder,
    MAX_RETRIES,
    Parse, Enrich, Validate  \* Model values

\* Definizione per override da cfg
StageOrderBuggy == <<Parse, Enrich, Validate>>

VARIABLES
    pipelineState, currentStage, completedStages, stageStates,
    stageRetries, compensationStack, failedStage, context

vars == <<pipelineState, currentStage, completedStages, stageStates,
          stageRetries, compensationStack, failedStage, context>>

PipelineStates == {"idle", "running", "failed", "compensating", "completed", "compensated"}
StageStates == {"pending", "running", "success", "failed", "skipped", "compensated"}
NumStages == Len(StageOrder)
NULL == "NULL"

Init ==
    /\ pipelineState = "idle"
    /\ currentStage = 0
    /\ completedStages = <<>>
    /\ stageStates = [s \in STAGES |-> "pending"]
    /\ stageRetries = [s \in STAGES |-> 0]
    /\ compensationStack = <<>>
    /\ failedStage = NULL
    /\ context = [parsed |-> FALSE, enriched |-> FALSE, validated |-> FALSE]

CurrentStageName == IF currentStage > 0 /\ currentStage <= NumStages
                    THEN StageOrder[currentStage] ELSE NULL

StartPipeline ==
    /\ pipelineState = "idle"
    /\ pipelineState' = "running"
    /\ currentStage' = 1
    /\ UNCHANGED <<completedStages, stageStates, stageRetries,
                   compensationStack, failedStage, context>>

BeginStage ==
    /\ pipelineState = "running"
    /\ currentStage > 0 /\ currentStage <= NumStages
    /\ stageStates[CurrentStageName] = "pending"
    /\ stageStates' = [stageStates EXCEPT ![CurrentStageName] = "running"]
    /\ UNCHANGED <<pipelineState, currentStage, completedStages,
                   stageRetries, compensationStack, failedStage, context>>

StageSuccess ==
    /\ pipelineState = "running"
    /\ currentStage > 0 /\ currentStage <= NumStages
    /\ stageStates[CurrentStageName] = "running"
    /\ stageStates' = [stageStates EXCEPT ![CurrentStageName] = "success"]
    /\ completedStages' = Append(completedStages, CurrentStageName)
    /\ compensationStack' = <<CurrentStageName>> \o compensationStack
    /\ context' =
         CASE CurrentStageName = Parse -> [context EXCEPT !.parsed = TRUE]
           [] CurrentStageName = Enrich -> [context EXCEPT !.enriched = TRUE]
           [] CurrentStageName = Validate -> [context EXCEPT !.validated = TRUE]
           [] OTHER -> context
    /\ currentStage' = currentStage + 1
    /\ UNCHANGED <<pipelineState, stageRetries, failedStage>>

(***************************************************************************
 * BUG #1: Stage skipped viene aggiunto erroneamente al compensation stack
 *
 * In un sistema corretto, uno stage skipped NON dovrebbe essere nel
 * compensation stack perché non ha eseguito nessuna azione da compensare.
 ***************************************************************************)
StageSkipBuggy ==
    /\ pipelineState = "running"
    /\ currentStage > 0 /\ currentStage <= NumStages
    /\ stageStates[CurrentStageName] = "running"
    /\ stageStates' = [stageStates EXCEPT ![CurrentStageName] = "skipped"]
    /\ currentStage' = currentStage + 1
    \* BUG: Aggiungiamo lo stage skipped al compensation stack!
    \* Questo è SBAGLIATO - uno stage skipped non ha nulla da compensare
    /\ compensationStack' = <<CurrentStageName>> \o compensationStack
    /\ UNCHANGED <<pipelineState, completedStages, stageRetries, failedStage, context>>

StageFailNonRecoverable ==
    /\ pipelineState = "running"
    /\ currentStage > 0 /\ currentStage <= NumStages
    /\ stageStates[CurrentStageName] = "running"
    /\ stageStates' = [stageStates EXCEPT ![CurrentStageName] = "failed"]
    /\ failedStage' = CurrentStageName
    /\ pipelineState' = "failed"
    /\ UNCHANGED <<currentStage, completedStages, stageRetries,
                   compensationStack, context>>

PipelineComplete ==
    /\ pipelineState = "running"
    /\ currentStage > NumStages
    /\ pipelineState' = "completed"
    /\ UNCHANGED <<currentStage, completedStages, stageStates,
                   stageRetries, compensationStack, failedStage, context>>

BeginCompensation ==
    /\ pipelineState = "failed"
    /\ Len(compensationStack) > 0
    /\ pipelineState' = "compensating"
    /\ UNCHANGED <<currentStage, completedStages, stageStates,
                   stageRetries, compensationStack, failedStage, context>>

FailWithoutCompensation ==
    /\ pipelineState = "failed"
    /\ Len(compensationStack) = 0
    /\ pipelineState' = "compensated"
    /\ UNCHANGED <<currentStage, completedStages, stageStates,
                   stageRetries, compensationStack, failedStage, context>>

(***************************************************************************
 * BUG #2: Compensazione non resetta il context correttamente
 *
 * Manca il caso per "Enrich" - il context.enriched non viene mai
 * resettato a FALSE durante la compensazione!
 ***************************************************************************)
CompensateStageBuggy ==
    /\ pipelineState = "compensating"
    /\ Len(compensationStack) > 0
    /\ LET stageToCompensate == Head(compensationStack)
       IN /\ stageStates' = [stageStates EXCEPT ![stageToCompensate] = "compensated"]
          /\ compensationStack' = Tail(compensationStack)
          \* BUG: Manca il caso Enrich! Il context.enriched non viene resettato!
          /\ context' =
               CASE stageToCompensate = Parse -> [context EXCEPT !.parsed = FALSE]
                 \* [] stageToCompensate = Enrich -> [context EXCEPT !.enriched = FALSE]  \* DIMENTICATO!
                 [] stageToCompensate = Validate -> [context EXCEPT !.validated = FALSE]
                 [] OTHER -> context
    /\ UNCHANGED <<pipelineState, currentStage, completedStages,
                   stageRetries, failedStage>>

CompensationComplete ==
    /\ pipelineState = "compensating"
    /\ Len(compensationStack) = 0
    /\ pipelineState' = "compensated"
    /\ UNCHANGED <<currentStage, completedStages, stageStates,
                   stageRetries, compensationStack, failedStage, context>>

\* Stati terminali - stuttering permesso
Terminated ==
    /\ pipelineState \in {"completed", "compensated"}
    /\ UNCHANGED vars

Next ==
    \/ StartPipeline
    \/ BeginStage
    \/ StageSuccess
    \/ StageSkipBuggy        \* Versione buggy
    \/ StageFailNonRecoverable
    \/ PipelineComplete
    \/ BeginCompensation
    \/ FailWithoutCompensation
    \/ CompensateStageBuggy  \* Versione buggy
    \/ CompensationComplete
    \/ Terminated

Fairness ==
    /\ WF_vars(StartPipeline)
    /\ WF_vars(BeginStage)
    /\ WF_vars(StageSuccess)
    /\ WF_vars(PipelineComplete)
    /\ WF_vars(BeginCompensation)
    /\ WF_vars(FailWithoutCompensation)
    /\ WF_vars(CompensateStageBuggy)
    /\ WF_vars(CompensationComplete)
    /\ SF_vars(StageFailNonRecoverable)
    /\ SF_vars(StageSkipBuggy)

Spec == Init /\ [][Next]_vars /\ Fairness

(***************************************************************************
 * INVARIANTI - TLC TROVERA' VIOLAZIONI!
 ***************************************************************************)

TypeInvariant ==
    /\ pipelineState \in PipelineStates
    /\ currentStage \in 0..NumStages + 1
    /\ \A s \in STAGES : stageStates[s] \in StageStates

\* Questa invariante sarà VIOLATA dal BUG #1
\* Uno stage skipped non dovrebbe MAI essere nel compensation stack
SkippedNotInCompensationStack ==
    \A s \in STAGES :
        stageStates[s] = "skipped" =>
            \A i \in 1..Len(compensationStack) : compensationStack[i] # s

\* Questa invariante sarà VIOLATA dal BUG #2
\* Dopo la compensazione completa, TUTTI i campi del context devono essere FALSE
CompensatedContextIsReset ==
    (pipelineState = "compensated" /\ Len(compensationStack) = 0) =>
        /\ context.parsed = FALSE
        /\ context.enriched = FALSE
        /\ context.validated = FALSE

=============================================================================
