plugins {
    id("org.gradle.toolchains.foojay-resolver-convention") version "1.0.0"
}

rootProject.name = "opensearch-freshness"

include("core", "catalog-loader", "churn-simulator", "push-indexer", "freshness-prober")
