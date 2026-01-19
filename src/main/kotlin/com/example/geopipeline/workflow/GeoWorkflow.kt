package com.example.geopipeline.workflow

import com.example.geopipeline.context.GeoPipelineContext
import io.temporal.workflow.WorkflowInterface
import io.temporal.workflow.WorkflowMethod

/**
 * Interfaccia del Workflow per la pipeline geografica.
 * Il workflow è l'orchestratore che coordina l'esecuzione degli stage.
 */
@WorkflowInterface
interface GeoWorkflow {

    /**
     * Metodo principale del workflow che esegue la pipeline completa.
     *
     * @param csvContent Il contenuto del file CSV da processare
     * @return Il context con i risultati della pipeline
     */
    @WorkflowMethod
    fun processPipeline(csvContent: String): GeoPipelineContext
}
