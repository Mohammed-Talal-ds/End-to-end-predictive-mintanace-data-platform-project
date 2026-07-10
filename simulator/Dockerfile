# Use the official Apache Spark image with Python support
FROM apache/spark-py:3.5.0

# Switch to root to install dependencies and download JARs
USER root

WORKDIR /app

# Install wget to download the JARs
RUN apt-get update && \
    apt-get install -y wget && \
    rm -rf /var/lib/apt/lists/*

# Set standard versions for compatibility (Spark 3.5 / Hadoop 3.3.x)
ENV SPARK_VERSION=3.5
ENV ICEBERG_VERSION=1.4.3
ENV HADOOP_VERSION=3.3.4
ENV AWS_SDK_VERSION=1.12.262
ENV POSTGRES_VERSION=42.6.0

# OPTION A: Download the required JARs directly into Spark's jars directory
RUN wget -q https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.4.3/iceberg-spark-runtime-3.5_2.12-1.4.3.jar -P /opt/spark/jars/ && \
    wget -q https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar -P /opt/spark/jars/ && \
    wget -q https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar -P /opt/spark/jars/ && \
    wget -q https://repo1.maven.org/maven2/org/postgresql/postgresql/42.6.0/postgresql-42.6.0.jar -P /opt/spark/jars/

# Copy your Python requirements and install them
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy the rest of your application code
COPY . .

# Switch back to the non-root spark user for security (standard for this base image)
USER spark

# Default command
CMD ["python", "-m", "app.main"]