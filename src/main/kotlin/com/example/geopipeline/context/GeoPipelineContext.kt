package com.example.geopipeline.context

import com.fasterxml.jackson.annotation.JsonIgnore
import com.fasterxml.jackson.annotation.JsonIgnoreProperties
import java.io.Serializable

/**
 * Rappresenta un singolo record geografico nella pipeline.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
data class GeoRecord(
    val id: String = "",
    val latitude: Double = 0.0,
    val longitude: Double = 0.0,
    var enrichedData: EnrichedData? = null,
    var validated: Boolean = false,
    var stored: Boolean = false,
    var errors: MutableList<String> = mutableListOf()
) : Serializable

/**
 * Dati arricchiti durante lo stage di enrichment.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
data class EnrichedData(
    val country: String? = null,
    val city: String? = null,
    val region: String? = null,
    val timezone: String? = null,
    val elevation: Double? = null
) : Serializable

/**
 * Stato della pipeline per tracciare quali stage sono stati completati.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
data class PipelineState(
    var parsed: Boolean = false,
    var enriched: Boolean = false,
    var validated: Boolean = false,
    var stored: Boolean = false
) : Serializable

/**
 * Context principale che trasporta il payload attraverso tutti gli stage della pipeline.
 * Implementa il pattern "Context Object" del Pipeline Architecture Manifesto.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
data class GeoPipelineContext(
    val workflowId: String = "",
    val rawCsvContent: String = "",
    var records: MutableList<GeoRecord> = mutableListOf(),
    var state: PipelineState = PipelineState(),
    var completedStages: MutableList<String> = mutableListOf(),
    var failedStage: String? = null,
    var errorMessage: String? = null,
    var compensationRequired: Boolean = false
) : Serializable {

    fun markStageCompleted(stageName: String) {
        completedStages.add(stageName)
    }

    fun markStageFailed(stageName: String, error: String) {
        failedStage = stageName
        errorMessage = error
        compensationRequired = true
    }

    fun needsCompensation(): Boolean = compensationRequired

    @JsonIgnore
    fun getCompletedStagesForCompensation(): List<String> = completedStages.reversed()
}
