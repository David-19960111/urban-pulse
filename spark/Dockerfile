FROM apache/spark:3.5.6-python3

# Conector Kafka para Spark 3.5.6 y sus dependencias (el driver y los executors usan esta imagen)
ADD https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.6/spark-sql-kafka-0-10_2.12-3.5.6.jar /opt/spark/jars/
ADD https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.6/spark-token-provider-kafka-0-10_2.12-3.5.6.jar /opt/spark/jars/
ADD https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar /opt/spark/jars/
ADD https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar /opt/spark/jars/

COPY streaming_job.py /opt/app/streaming_job.py

# Permisos explícitos: que el usuario spark pueda leer jars y código
USER root
RUN chmod 755 /opt/app /opt/spark/jars \
 && chmod 644 /opt/app/streaming_job.py /opt/spark/jars/spark-sql-kafka-0-10_2.12-3.5.6.jar \
              /opt/spark/jars/spark-token-provider-kafka-0-10_2.12-3.5.6.jar \
              /opt/spark/jars/kafka-clients-3.4.1.jar /opt/spark/jars/commons-pool2-2.11.1.jar
USER spark