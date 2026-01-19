package com.example.geopipeline.workflow

import com.example.geopipeline.activity.GeoActivities
import com.example.geopipeline.context.GeoPipelineContext
import io.temporal.activity.ActivityOptions
import io.temporal.common.RetryOptions
import io.temporal.failure.ActivityFailure
import io.temporal.workflow.Saga
import io.temporal.workflow.Workflow
import mu.KotlinLogging
import java.time.Duration

private val logger = KotlinLogging.logger {}

/**
 * Implementazione del GeoWorkflow con Saga Pattern.
 *
 * Il Saga Pattern di Temporal permette di definire azioni di compensazione
 * per ogni stage della pipeline. Se uno stage fallisce, le compensazioni
 * vengono eseguite in ordine inverso (LIFO).
 */
class GeoWorkflowImpl : GeoWorkflow {

    /**
     * Configurazione delle Activity con retry e timeout.
     */
    private val activityOptions = ActivityOptions.newBuilder()
        .setStartToCloseTimeout(Duration.ofMinutes(5))
        .setRetryOptions(
            RetryOptions.newBuilder()
                .setInitialInterval(Duration.ofSeconds(1))
                .setMaximumInterval(Duration.ofSeconds(30))
                .setBackoffCoefficient(2.0)
                .setMaximumAttempts(3)
                .build()
        )
        .build()

    /**
     * Stub per invocare le activities.
     */
    private val activities: GeoActivities = Workflow.newActivityStub(
        GeoActivities::class.java,
        activityOptions
    )

    override fun processPipeline(csvContent: String): GeoPipelineContext {
        val workflowId = Workflow.getInfo().workflowId
        logger.info { "Workflow $workflowId: Inizio pipeline" }

        // Inizializza il context
        var context = GeoPipelineContext(
            workflowId = workflowId,
            rawCsvContent = csvContent
        )

        // Configurazione Saga con compensazione parallela disabilitata
        // per garantire l'ordine inverso delle compensazioni
        val sagaOptions = Saga.Options.Builder()
            .setParallelCompensation(false)
            .setContinueWithError(true)
            .build()

        val saga = Saga(sagaOptions)

        try {
            // ========================================
            // STAGE 1: PARSING
            // ========================================
            logger.info { "Workflow $workflowId: Esecuzione stage PARSING" }

            // Registra la compensazione PRIMA di eseguire l'activity
            saga.addCompensation { activities.compensateParsing(context) }

            context = activities.parseCsv(context)
            logger.info { "Workflow $workflowId: PARSING completato - ${context.records.size} record" }

            // ========================================
            // STAGE 2: ENRICHMENT
            // ========================================
            logger.info { "Workflow $workflowId: Esecuzione stage ENRICHMENT" }

            saga.addCompensation { activities.compensateEnrichment(context) }

            context = activities.enrichData(context)
            logger.info { "Workflow $workflowId: ENRICHMENT completato" }

            // ========================================
            // STAGE 3: VALIDATION
            // ========================================
            logger.info { "Workflow $workflowId: Esecuzione stage VALIDATION" }

            saga.addCompensation { activities.compensateValidation(context) }

            context = activities.validateRecords(context)
            logger.info { "Workflow $workflowId: VALIDATION completato" }

            // ========================================
            // STAGE 4: STORAGE
            // ========================================
            logger.info { "Workflow $workflowId: Esecuzione stage STORAGE" }

            saga.addCompensation { activities.compensateStorage(context) }

            context = activities.storeRecords(context)
            logger.info { "Workflow $workflowId: STORAGE completato" }

            // ========================================
            // SUCCESS
            // ========================================
            logger.info { "Workflow $workflowId: Pipeline completata con successo!" }
            return context

        } catch (e: ActivityFailure) {
            // Estrai l'eccezione originale se possibile
            val cause = e.cause?.cause ?: e.cause ?: e
            val errorMessage = cause.message ?: "Errore sconosciuto"

            logger.error { "Workflow $workflowId: Errore nella pipeline - $errorMessage" }
            logger.info { "Workflow $workflowId: Avvio compensazione (Saga rollback)" }

            // Segna il context come fallito
            context.markStageFailed(
                stageName = extractFailedStage(e),
                error = errorMessage
            )

            // Esegui le compensazioni in ordine inverso
            saga.compensate()

            logger.info { "Workflow $workflowId: Compensazione completata" }
            return context
        }
    }

    /**
     * Estrae il nome dello stage che ha fallito dall'eccezione.
     */
    private fun extractFailedStage(e: ActivityFailure): String {
        val activityType = e.activityType ?: return "UNKNOWN"
        return when {
            activityType.contains("parseCsv", ignoreCase = true) -> "PARSING"
            activityType.contains("enrichData", ignoreCase = true) -> "ENRICHMENT"
            activityType.contains("validateRecords", ignoreCase = true) -> "VALIDATION"
            activityType.contains("storeRecords", ignoreCase = true) -> "STORAGE"
            else -> "UNKNOWN"
        }
    }
}
