package com.example.geopipeline.activity

import com.example.geopipeline.context.GeoPipelineContext
import io.temporal.activity.ActivityInterface
import io.temporal.activity.ActivityMethod

/**
 * Interfaccia delle Activities per la pipeline geografica.
 * Ogni metodo rappresenta uno stage atomico della pipeline.
 */
@ActivityInterface
interface GeoActivities {

    /**
     * Stage 1: Parsing del CSV in GeoRecords.
     */
    @ActivityMethod
    fun parseCsv(context: GeoPipelineContext): GeoPipelineContext

    /**
     * Stage 2: Arricchimento dei dati geografici.
     */
    @ActivityMethod
    fun enrichData(context: GeoPipelineContext): GeoPipelineContext

    /**
     * Stage 3: Validazione dei record.
     */
    @ActivityMethod
    fun validateRecords(context: GeoPipelineContext): GeoPipelineContext

    /**
     * Stage 4: Salvataggio persistente dei dati.
     */
    @ActivityMethod
    fun storeRecords(context: GeoPipelineContext): GeoPipelineContext

    // --- Compensation Activities (Saga Pattern) ---

    /**
     * Compensazione per annullare il parsing.
     */
    @ActivityMethod
    fun compensateParsing(context: GeoPipelineContext): GeoPipelineContext

    /**
     * Compensazione per annullare l'enrichment.
     */
    @ActivityMethod
    fun compensateEnrichment(context: GeoPipelineContext): GeoPipelineContext

    /**
     * Compensazione per annullare la validazione.
     */
    @ActivityMethod
    fun compensateValidation(context: GeoPipelineContext): GeoPipelineContext

    /**
     * Compensazione per annullare lo storage.
     */
    @ActivityMethod
    fun compensateStorage(context: GeoPipelineContext): GeoPipelineContext
}
