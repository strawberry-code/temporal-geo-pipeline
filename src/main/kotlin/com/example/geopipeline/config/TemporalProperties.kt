package com.example.geopipeline.config

import org.springframework.boot.context.properties.ConfigurationProperties

@ConfigurationProperties(prefix = "temporal")
data class TemporalProperties(
    val serviceAddress: String = "localhost:7233",
    val namespace: String = "default",
    val taskQueue: String = "geo-pipeline-queue"
)
