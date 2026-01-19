package com.example.geopipeline.controller

import com.example.geopipeline.config.TemporalProperties
import com.example.geopipeline.context.GeoPipelineContext
import com.example.geopipeline.workflow.GeoWorkflow
import io.temporal.client.WorkflowClient
import io.temporal.client.WorkflowOptions
import mu.KotlinLogging
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.*
import org.springframework.web.multipart.MultipartFile
import java.util.UUID

private val logger = KotlinLogging.logger {}

/**
 * DTO per la risposta dell'avvio pipeline.
 */
data class PipelineStartResponse(
    val workflowId: String,
    val message: String,
    val status: String
)

/**
 * DTO per la risposta sullo stato della pipeline.
 */
data class PipelineStatusResponse(
    val workflowId: String,
    val status: String,
    val completedStages: List<String>,
    val failedStage: String?,
    val errorMessage: String?,
    val recordCount: Int,
    val context: GeoPipelineContext?
)

/**
 * REST Controller per gestire la pipeline geografica.
 */
@RestController
@RequestMapping("/api/pipeline")
class PipelineController(
    private val workflowClient: WorkflowClient,
    private val temporalProperties: TemporalProperties
) {

    /**
     * POST /api/pipeline/start
     *
     * Avvia una nuova pipeline con upload di file CSV.
     */
    @PostMapping("/start")
    fun startPipeline(
        @RequestParam("file") file: MultipartFile
    ): ResponseEntity<PipelineStartResponse> {
        logger.info { "Ricevuta richiesta di avvio pipeline con file: ${file.originalFilename}" }

        // Validazione file
        if (file.isEmpty) {
            return ResponseEntity.badRequest().body(
                PipelineStartResponse(
                    workflowId = "",
                    message = "Il file è vuoto",
                    status = "ERROR"
                )
            )
        }

        val csvContent = String(file.bytes, Charsets.UTF_8)
        val workflowId = "geo-pipeline-${UUID.randomUUID()}"

        // Configura le opzioni del workflow
        val workflowOptions = WorkflowOptions.newBuilder()
            .setWorkflowId(workflowId)
            .setTaskQueue(temporalProperties.taskQueue)
            .build()

        // Crea lo stub del workflow
        val workflow = workflowClient.newWorkflowStub(
            GeoWorkflow::class.java,
            workflowOptions
        )

        // Avvia il workflow in modo asincrono
        WorkflowClient.start(workflow::processPipeline, csvContent)

        logger.info { "Pipeline avviata con workflowId: $workflowId" }

        return ResponseEntity.ok(
            PipelineStartResponse(
                workflowId = workflowId,
                message = "Pipeline avviata con successo",
                status = "STARTED"
            )
        )
    }

    /**
     * POST /api/pipeline/start/sync
     *
     * Avvia una nuova pipeline e attende il completamento (sincrono).
     */
    @PostMapping("/start/sync")
    fun startPipelineSync(
        @RequestParam("file") file: MultipartFile
    ): ResponseEntity<PipelineStatusResponse> {
        logger.info { "Ricevuta richiesta di avvio pipeline sincrona con file: ${file.originalFilename}" }

        if (file.isEmpty) {
            return ResponseEntity.badRequest().body(
                PipelineStatusResponse(
                    workflowId = "",
                    status = "ERROR",
                    completedStages = emptyList(),
                    failedStage = null,
                    errorMessage = "Il file è vuoto",
                    recordCount = 0,
                    context = null
                )
            )
        }

        val csvContent = String(file.bytes, Charsets.UTF_8)
        val workflowId = "geo-pipeline-${UUID.randomUUID()}"

        val workflowOptions = WorkflowOptions.newBuilder()
            .setWorkflowId(workflowId)
            .setTaskQueue(temporalProperties.taskQueue)
            .build()

        val workflow = workflowClient.newWorkflowStub(
            GeoWorkflow::class.java,
            workflowOptions
        )

        // Esegui il workflow in modo sincrono
        val result = workflow.processPipeline(csvContent)

        val status = if (result.needsCompensation()) "FAILED_WITH_COMPENSATION" else "COMPLETED"

        logger.info { "Pipeline completata con workflowId: $workflowId, status: $status" }

        return ResponseEntity.ok(
            PipelineStatusResponse(
                workflowId = workflowId,
                status = status,
                completedStages = result.completedStages,
                failedStage = result.failedStage,
                errorMessage = result.errorMessage,
                recordCount = result.records.size,
                context = result
            )
        )
    }

    /**
     * GET /api/pipeline/status/{workflowId}
     *
     * Ottiene lo stato di una pipeline esistente.
     */
    @GetMapping("/status/{workflowId}")
    fun getPipelineStatus(
        @PathVariable workflowId: String
    ): ResponseEntity<PipelineStatusResponse> {
        logger.info { "Richiesto stato per workflow: $workflowId" }

        return try {
            // Prova a ottenere il risultato (blocca se non completato)
            val result = workflowClient.newUntypedWorkflowStub(workflowId)
                .getResult(GeoPipelineContext::class.java)

            val status = if (result.needsCompensation()) "FAILED_WITH_COMPENSATION" else "COMPLETED"

            ResponseEntity.ok(
                PipelineStatusResponse(
                    workflowId = workflowId,
                    status = status,
                    completedStages = result.completedStages,
                    failedStage = result.failedStage,
                    errorMessage = result.errorMessage,
                    recordCount = result.records.size,
                    context = result
                )
            )
        } catch (e: Exception) {
            logger.error(e) { "Errore nel recupero stato workflow: $workflowId" }
            ResponseEntity.notFound().build()
        }
    }
}
