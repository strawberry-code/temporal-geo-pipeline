package com.example.geopipeline.activity

import com.example.geopipeline.context.EnrichedData
import com.example.geopipeline.context.GeoPipelineContext
import com.example.geopipeline.context.GeoRecord
import com.example.geopipeline.exception.EnrichmentException
import com.example.geopipeline.exception.ParsingException
import com.example.geopipeline.exception.StorageException
import com.example.geopipeline.exception.ValidationException
import com.opencsv.CSVReaderBuilder
import mu.KotlinLogging
import org.springframework.stereotype.Component
import java.io.StringReader

private val logger = KotlinLogging.logger {}

/**
 * Implementazione delle GeoActivities.
 * Ogni metodo è uno stage atomico che può fallire e richiedere compensazione.
 */
@Component
class GeoActivitiesImpl : GeoActivities {

    companion object {
        const val STAGE_PARSING = "PARSING"
        const val STAGE_ENRICHMENT = "ENRICHMENT"
        const val STAGE_VALIDATION = "VALIDATION"
        const val STAGE_STORAGE = "STORAGE"
    }

    // ========================
    // FORWARD ACTIVITIES
    // ========================

    override fun parseCsv(context: GeoPipelineContext): GeoPipelineContext {
        logger.info { "Stage PARSING: Inizio parsing CSV per workflow ${context.workflowId}" }

        try {
            val reader = CSVReaderBuilder(StringReader(context.rawCsvContent))
                .withSkipLines(1) // Skip header
                .build()

            val records = reader.readAll().mapNotNull { row ->
                if (row.size >= 3) {
                    GeoRecord(
                        id = row[0].trim(),
                        latitude = row[1].trim().toDouble(),
                        longitude = row[2].trim().toDouble()
                    )
                } else null
            }.toMutableList()

            context.records = records
            context.state.parsed = true
            context.markStageCompleted(STAGE_PARSING)

            logger.info { "Stage PARSING: Completato. Parsed ${records.size} record" }
            return context

        } catch (e: Exception) {
            logger.error(e) { "Stage PARSING: Errore durante il parsing" }
            throw ParsingException("Errore parsing CSV: ${e.message}", e)
        }
    }

    override fun enrichData(context: GeoPipelineContext): GeoPipelineContext {
        logger.info { "Stage ENRICHMENT: Inizio arricchimento per ${context.records.size} record" }

        try {
            context.records.forEach { record ->
                // Simulazione arricchimento basato su coordinate
                record.enrichedData = enrichByCoordinates(record.latitude, record.longitude)
            }

            context.state.enriched = true
            context.markStageCompleted(STAGE_ENRICHMENT)

            logger.info { "Stage ENRICHMENT: Completato" }
            return context

        } catch (e: Exception) {
            logger.error(e) { "Stage ENRICHMENT: Errore durante l'arricchimento" }
            throw EnrichmentException("Errore enrichment: ${e.message}", e)
        }
    }

    override fun validateRecords(context: GeoPipelineContext): GeoPipelineContext {
        logger.info { "Stage VALIDATION: Inizio validazione per ${context.records.size} record" }

        try {
            var allValid = true

            context.records.forEach { record ->
                val errors = mutableListOf<String>()

                // Validazione coordinate
                if (record.latitude < -90 || record.latitude > 90) {
                    errors.add("Latitudine fuori range: ${record.latitude}")
                }
                if (record.longitude < -180 || record.longitude > 180) {
                    errors.add("Longitudine fuori range: ${record.longitude}")
                }

                // Validazione enrichment
                if (record.enrichedData == null) {
                    errors.add("Dati arricchiti mancanti")
                }

                record.errors = errors
                record.validated = errors.isEmpty()

                if (!record.validated) allValid = false
            }

            if (!allValid) {
                val invalidCount = context.records.count { !it.validated }
                throw ValidationException("Trovati $invalidCount record non validi")
            }

            context.state.validated = true
            context.markStageCompleted(STAGE_VALIDATION)

            logger.info { "Stage VALIDATION: Completato. Tutti i record sono validi" }
            return context

        } catch (e: ValidationException) {
            throw e
        } catch (e: Exception) {
            logger.error(e) { "Stage VALIDATION: Errore durante la validazione" }
            throw ValidationException("Errore validazione: ${e.message}", e)
        }
    }

    override fun storeRecords(context: GeoPipelineContext): GeoPipelineContext {
        logger.info { "Stage STORAGE: Inizio salvataggio per ${context.records.size} record" }

        try {
            // Simulazione salvataggio su database/storage
            context.records.forEach { record ->
                // In un caso reale qui si salverebbe su DB
                logger.debug { "Salvando record ${record.id}: (${record.latitude}, ${record.longitude})" }
                record.stored = true
            }

            context.state.stored = true
            context.markStageCompleted(STAGE_STORAGE)

            logger.info { "Stage STORAGE: Completato. Salvati ${context.records.size} record" }
            return context

        } catch (e: Exception) {
            logger.error(e) { "Stage STORAGE: Errore durante il salvataggio" }
            throw StorageException("Errore storage: ${e.message}", e)
        }
    }

    // ========================
    // COMPENSATION ACTIVITIES (Saga Pattern)
    // ========================

    override fun compensateParsing(context: GeoPipelineContext): GeoPipelineContext {
        logger.warn { "COMPENSATION PARSING: Annullamento parsing per workflow ${context.workflowId}" }

        // Pulizia dei record parsati
        context.records.clear()
        context.state.parsed = false

        logger.info { "COMPENSATION PARSING: Completato" }
        return context
    }

    override fun compensateEnrichment(context: GeoPipelineContext): GeoPipelineContext {
        logger.warn { "COMPENSATION ENRICHMENT: Annullamento enrichment per workflow ${context.workflowId}" }

        // Rimozione dati arricchiti
        context.records.forEach { record ->
            record.enrichedData = null
        }
        context.state.enriched = false

        logger.info { "COMPENSATION ENRICHMENT: Completato" }
        return context
    }

    override fun compensateValidation(context: GeoPipelineContext): GeoPipelineContext {
        logger.warn { "COMPENSATION VALIDATION: Annullamento validazione per workflow ${context.workflowId}" }

        // Reset stato validazione
        context.records.forEach { record ->
            record.validated = false
            record.errors.clear()
        }
        context.state.validated = false

        logger.info { "COMPENSATION VALIDATION: Completato" }
        return context
    }

    override fun compensateStorage(context: GeoPipelineContext): GeoPipelineContext {
        logger.warn { "COMPENSATION STORAGE: Annullamento storage per workflow ${context.workflowId}" }

        // In un caso reale qui si eliminerebbero i record dal DB
        context.records.forEach { record ->
            logger.debug { "Eliminando record ${record.id} dallo storage" }
            record.stored = false
        }
        context.state.stored = false

        logger.info { "COMPENSATION STORAGE: Completato" }
        return context
    }

    // ========================
    // HELPER METHODS
    // ========================

    /**
     * Simula l'arricchimento dei dati in base alle coordinate.
     * In un caso reale si userebbe un servizio di geocoding.
     */
    private fun enrichByCoordinates(lat: Double, lon: Double): EnrichedData {
        // Mapping semplificato per le città italiane del CSV di esempio
        return when {
            lat in 45.0..46.0 && lon in 9.0..10.0 -> EnrichedData(
                country = "Italia",
                city = "Milano",
                region = "Lombardia",
                timezone = "Europe/Rome",
                elevation = 120.0
            )
            lat in 41.0..42.5 && lon in 12.0..13.0 -> EnrichedData(
                country = "Italia",
                city = "Roma",
                region = "Lazio",
                timezone = "Europe/Rome",
                elevation = 21.0
            )
            lat in 40.0..41.0 && lon in 14.0..15.0 -> EnrichedData(
                country = "Italia",
                city = "Napoli",
                region = "Campania",
                timezone = "Europe/Rome",
                elevation = 17.0
            )
            lat in 43.0..44.0 && lon in 11.0..12.0 -> EnrichedData(
                country = "Italia",
                city = "Firenze",
                region = "Toscana",
                timezone = "Europe/Rome",
                elevation = 50.0
            )
            lat in 44.5..45.5 && lon in 7.0..8.0 -> EnrichedData(
                country = "Italia",
                city = "Torino",
                region = "Piemonte",
                timezone = "Europe/Rome",
                elevation = 239.0
            )
            else -> EnrichedData(
                country = "Unknown",
                city = "Unknown",
                region = "Unknown",
                timezone = "UTC",
                elevation = 0.0
            )
        }
    }
}
