# Spark image (Linux) to run the lakehouse jobs.
# Avoids Hadoop native-library problems on native Windows.
FROM apache/spark:3.5.3

USER root
# delta-spark (for delta.tables) + boto3 (to list the _delta_log)
RUN python3 -m pip install --no-cache-dir delta-spark==3.2.0 boto3 && \
    mkdir -p /home/spark/.ivy2/cache /home/spark/.ivy2/jars && \
    chown -R spark:spark /home/spark

USER spark
