FROM bitnamilegacy/spark:3.4.1

USER root

# Download PostgreSQL JDBC driver using built-in python3 (avoids EOL Debian bullseye apt-get)
RUN python3 -c "import urllib.request; urllib.request.urlretrieve('https://jdbc.postgresql.org/download/postgresql-42.6.0.jar', '/opt/bitnami/spark/jars/postgresql-42.6.0.jar')"

# Copy requirements and install
COPY spark/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# Create checkpoints directory
RUN mkdir -p /tmp/spark-checkpoints-traffic /tmp/spark-checkpoints-gps && \
    chmod -R 777 /tmp/spark-checkpoints-traffic /tmp/spark-checkpoints-gps

USER 1001
