package com.example.geopipeline.exception

/**
 * Eccezione base per errori della pipeline.
 */
open class PipelineException(
    message: String,
    val stage: String,
    cause: Throwable? = null
) : RuntimeException(message, cause)

class ParsingException(message: String, cause: Throwable? = null) :
    PipelineException(message, "PARSING", cause)

class EnrichmentException(message: String, cause: Throwable? = null) :
    PipelineException(message, "ENRICHMENT", cause)

class ValidationException(message: String, cause: Throwable? = null) :
    PipelineException(message, "VALIDATION", cause)

class StorageException(message: String, cause: Throwable? = null) :
    PipelineException(message, "STORAGE", cause)
