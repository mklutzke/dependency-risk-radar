# Spark 3.5.3 (same version as requirements.txt) + GCS connector + the pipeline code.
# Built by Cloud Build (infra/02_build_image.sh) so the image is linux/amd64 like
# the GKE nodes, whatever laptop you are on.
FROM apache/spark:3.5.3-java17-python3

USER root

# Hadoop connector so Spark can read/write gs:// paths. Auth comes from the GKE
# node's service account via the metadata server: no key files in the image.
ARG GCS_CONNECTOR=hadoop3-2.2.18
ADD https://repo1.maven.org/maven2/com/google/cloud/bigdataoss/gcs-connector/${GCS_CONNECTOR}/gcs-connector-${GCS_CONNECTOR}-shaded.jar \
    /opt/spark/jars/gcs-connector-${GCS_CONNECTOR}-shaded.jar
RUN chmod 644 /opt/spark/jars/gcs-connector-*.jar

# google-cloud-storage: used by pipeline/01 (landing) to upload raw files as-is.
RUN (python3 -m pip --version >/dev/null 2>&1 || \
       (apt-get update && apt-get install -y --no-install-recommends python3-pip && rm -rf /var/lib/apt/lists/*)) \
 && python3 -m pip install --no-cache-dir "google-cloud-storage>=2.14,<3" "requests>=2.31"

COPY infra/spark-image/spark-defaults.conf /opt/spark/conf/spark-defaults.conf
COPY pipeline/ /opt/drr/pipeline/
RUN chmod -R a+rX /opt/drr /opt/spark/conf

WORKDIR /opt/drr
USER 185
