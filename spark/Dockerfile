FROM apache/spark:3.5.0

USER root

# --------------------------------------------------
# Install Python
# --------------------------------------------------

RUN apt-get update && \
    apt-get install -y python3 python3-pip && \
    ln -sf /usr/bin/python3 /usr/bin/python

RUN python3 --version
RUN pip3 --version

RUN apt-get update && \
    apt-get install -y \
        python3 \
        python3-pip && \
    ln -sf /usr/bin/python3 /usr/bin/python && \
    rm -rf /var/lib/apt/lists/*

# --------------------------------------------------
# Python packages
# --------------------------------------------------

COPY requirements.txt /tmp/

RUN pip3 install \
    --no-cache-dir \
    -r /tmp/requirements.txt

# --------------------------------------------------
# Environment
# --------------------------------------------------

ENV PYSPARK_PYTHON=python3

ENV PYTHONUNBUFFERED=1

ENV PYTHONDONTWRITEBYTECODE=1

ENV SPARK_HOME=/opt/spark

USER spark