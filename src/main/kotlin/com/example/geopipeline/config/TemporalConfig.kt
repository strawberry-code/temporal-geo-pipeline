package com.example.geopipeline.config

import com.example.geopipeline.activity.GeoActivitiesImpl
import com.example.geopipeline.workflow.GeoWorkflowImpl
import io.temporal.client.WorkflowClient
import io.temporal.client.WorkflowClientOptions
import io.temporal.serviceclient.WorkflowServiceStubs
import io.temporal.serviceclient.WorkflowServiceStubsOptions
import io.temporal.worker.Worker
import io.temporal.worker.WorkerFactory
import io.temporal.worker.WorkerOptions
import jakarta.annotation.PreDestroy
import mu.KotlinLogging
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration

private val logger = KotlinLogging.logger {}

/**
 * Configurazione di Temporal per Spring Boot.
 * Crea e gestisce il WorkflowClient, WorkerFactory e Worker come Spring Beans.
 */
@Configuration
@EnableConfigurationProperties(TemporalProperties::class)
class TemporalConfig(
    private val temporalProperties: TemporalProperties,
    private val geoActivitiesImpl: GeoActivitiesImpl
) {

    private var workerFactory: WorkerFactory? = null

    /**
     * Crea lo stub per connettersi al servizio Temporal.
     */
    @Bean
    fun workflowServiceStubs(): WorkflowServiceStubs {
        logger.info { "Connessione a Temporal server: ${temporalProperties.serviceAddress}" }

        val options = WorkflowServiceStubsOptions.newBuilder()
            .setTarget(temporalProperties.serviceAddress)
            .build()

        return WorkflowServiceStubs.newServiceStubs(options)
    }

    /**
     * Crea il WorkflowClient per interagire con Temporal.
     */
    @Bean
    fun workflowClient(workflowServiceStubs: WorkflowServiceStubs): WorkflowClient {
        logger.info { "Creazione WorkflowClient per namespace: ${temporalProperties.namespace}" }

        val options = WorkflowClientOptions.newBuilder()
            .setNamespace(temporalProperties.namespace)
            .build()

        return WorkflowClient.newInstance(workflowServiceStubs, options)
    }

    /**
     * Crea il WorkerFactory per gestire i worker.
     */
    @Bean
    fun workerFactory(workflowClient: WorkflowClient): WorkerFactory {
        val factory = WorkerFactory.newInstance(workflowClient)
        this.workerFactory = factory
        return factory
    }

    /**
     * Crea, configura e avvia il Worker che eseguirà workflow e activities.
     */
    @Bean
    fun geoWorker(workerFactory: WorkerFactory): Worker {
        logger.info { "Creazione Worker per task queue: ${temporalProperties.taskQueue}" }

        val workerOptions = WorkerOptions.newBuilder()
            .setMaxConcurrentActivityExecutionSize(10)
            .setMaxConcurrentWorkflowTaskExecutionSize(10)
            .build()

        val worker = workerFactory.newWorker(
            temporalProperties.taskQueue,
            workerOptions
        )

        // Registra il workflow
        worker.registerWorkflowImplementationTypes(GeoWorkflowImpl::class.java)

        // Registra le activities (usando l'istanza Spring-managed)
        worker.registerActivitiesImplementations(geoActivitiesImpl)

        logger.info { "Worker configurato con GeoWorkflow e GeoActivities" }

        // Avvia il WorkerFactory dopo la configurazione del worker
        logger.info { "Avvio Temporal Worker Factory..." }
        workerFactory.start()
        logger.info { "Temporal Worker Factory avviato con successo!" }

        return worker
    }

    /**
     * Ferma il WorkerFactory alla chiusura dell'applicazione.
     */
    @PreDestroy
    fun stopWorker() {
        logger.info { "Arresto Temporal Worker Factory..." }
        workerFactory?.shutdown()
        logger.info { "Temporal Worker Factory arrestato" }
    }
}
