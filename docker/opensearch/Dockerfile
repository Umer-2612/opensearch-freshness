ARG OPENSEARCH_VERSION=3.10.1
FROM opensearchproject/opensearch:${OPENSEARCH_VERSION}
ARG OPENSEARCH_VERSION
# Pull-based ingestion from Kafka ships as a separate plugin.
RUN /usr/share/opensearch/bin/opensearch-plugin install --batch ingestion-kafka
