# syntax=docker/dockerfile:1.10
# ---------------------------------------------------------------------------
# Spark + JVM Iceberg image for v4-tree-lab ground-truth experiments.
#
# Base: the official Apache Spark image (Spark 4.1, Scala 2.13, Java 17,
# Python 3 for PySpark). On top we add:
#   1. iceberg-spark-runtime : the JVM Iceberg library packaged for Spark.
#   2. sqlite-jdbc           : JDBC driver so Iceberg's JdbcCatalog can keep
#                              its table pointers in a SQLite file.
#   3. v4lab-metrics-reporter: our own small Java class that writes Iceberg
#                              scan/commit metrics as JSON lines.
#
# Two build stages:
#   reporter-build : compiles the Java metrics reporter against the Iceberg jar
#   runtime        : the final image (only the compiled jar is carried over)
#
# Every version is pinned and every download is verified against the
# SHA-256 published on Maven Central, so the build is reproducible and a
# tampered or corrupted jar fails the build instead of silently loading.
# ---------------------------------------------------------------------------

# Global build arguments (visible to every stage that re-declares them).
# Base image pinned by tag AND digest: a tag can be re-pushed upstream, a digest cannot.
ARG SPARK_IMAGE=apache/spark:4.1.4-scala2.13-java17-python3-ubuntu@sha256:c67c7b23fc68fad1d7fd175fa22680722635feccea68dec97afb9f3ff9deeda5
ARG ICEBERG_VERSION=1.12.0
ARG ICEBERG_SHA256=3123c3798af642dd537230923548e013ef41cc28b6626e5225808cf5670a0f82
ARG SQLITE_JDBC_VERSION=3.54.1.0
ARG SQLITE_JDBC_SHA256=f8dce420a6016278497f4f0560f65602b9db858de141b541cf91a4644ebe4639

# ===========================================================================
# Stage 1: compile the metrics reporter.
# The Spark base image ships a full JDK (javac included), so the same pinned
# image is reused here instead of pulling a separate JDK image.
# ===========================================================================
FROM ${SPARK_IMAGE} AS reporter-build
ARG ICEBERG_VERSION
ARG ICEBERG_SHA256

USER root
WORKDIR /build

# Iceberg jar is needed on the compile classpath (MetricsReporter, parsers).
ADD --checksum=sha256:${ICEBERG_SHA256} --chmod=644 \
    https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/${ICEBERG_VERSION}/iceberg-spark-runtime-4.1_2.13-${ICEBERG_VERSION}.jar \
    /build/lib/iceberg-spark-runtime.jar

COPY metrics-reporter/src /build/src

# --release 17 targets the Java 17 runtime used by the final image.
RUN javac --release 17 \
        -cp /build/lib/iceberg-spark-runtime.jar \
        -d /build/classes \
        $(find /build/src -name '*.java') \
    && jar --create --file /build/v4lab-metrics-reporter.jar -C /build/classes .

# ===========================================================================
# Stage 2: runtime image.
# ===========================================================================
FROM ${SPARK_IMAGE} AS runtime
ARG ICEBERG_VERSION
ARG ICEBERG_SHA256
ARG SQLITE_JDBC_VERSION
ARG SQLITE_JDBC_SHA256

# Root is needed only to install files into the Spark distribution.
USER root

# Jars placed in $SPARK_HOME/jars are on Spark's classpath automatically.
# --checksum makes BuildKit verify the download; --chmod makes the files
# world-readable (remote ADD defaults to 0600, unreadable by the spark user).
ADD --checksum=sha256:${ICEBERG_SHA256} --chmod=644 \
    https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/${ICEBERG_VERSION}/iceberg-spark-runtime-4.1_2.13-${ICEBERG_VERSION}.jar \
    /opt/spark/jars/

ADD --checksum=sha256:${SQLITE_JDBC_SHA256} --chmod=644 \
    https://repo1.maven.org/maven2/org/xerial/sqlite-jdbc/${SQLITE_JDBC_VERSION}/sqlite-jdbc-${SQLITE_JDBC_VERSION}.jar \
    /opt/spark/jars/

# Our compiled metrics reporter from stage 1.
COPY --from=reporter-build --chmod=644 /build/v4lab-metrics-reporter.jar /opt/spark/jars/

# Create directories explicitly (mode 755) before copying into them.
#   /opt/spark/conf : Spark config dir. It does not exist in the base image;
#                     if COPY --chmod created it, the 644 mode would also be
#                     applied to the directory, making it untraversable and
#                     causing Spark to silently ignore spark-defaults.conf.
#   /warehouse      : Iceberg data + metadata files (bind-mounted from host)
#   /catalog        : SQLite catalog database (Docker named volume)
#   /results        : experiment outputs (bind-mounted from host)
# Data directories are owned by the image's non-root "spark" user (uid 185).
RUN mkdir -p -m 755 /opt/spark/conf /warehouse /catalog /results \
    && chown spark:spark /warehouse /catalog /results

# Spark configuration: Iceberg catalog, extensions, session settings.
COPY --chmod=644 spark-defaults.conf /opt/spark/conf/spark-defaults.conf

# Make spark-submit, spark-sql and pyspark callable without full paths.
ENV PATH="/opt/spark/bin:${PATH}"

# Drop back to the unprivileged user for everything at runtime.
USER spark
WORKDIR /lab
