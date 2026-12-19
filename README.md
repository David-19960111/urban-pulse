# Plataforma de Muestreo Urbano en Tiempo Real

Pipeline de datos distribuido sobre Kubernetes: sensores urbanos simulados → Apache Kafka → Spark Structured Streaming.
Cada minuto calcula, por sensor, el promedio de temperatura y de calidad del aire.

## Arquitectura

```mermaid
flowchart LR
  subgraph NS[Namespace urban-platform]
    P[sensor-producer<br/>Python + kafka-python] -->|JSON, clave = sensor_id| K[(Kafka KRaft - StatefulSet<br/>tópico urban_sensors<br/>3 particiones)]
    J[Job create-topic] -->|crea el tópico| K
    K -->|readStream| D[spark-driver<br/>Structured Streaming]
    D -->|crea pods| E1[executor 1]
    D -->|crea pods| E2[executor 2]
    E1 & E2 --> K
    D --> L[Logs: promedios por ventana]
    D --- C[(PVC spark-checkpoints)]
    E1 & E2 --- C
  end
  CM[ConfigMaps<br/>kafka-config, pipeline-config, spark-config] -.-> P & K & D
```

- **Kafka** corre en modo KRaft (sin ZooKeeper), con un broker.
- **Spark** usa el modo nativo de Kubernetes: el driver crea los executors como pods (requiere el RBAC de `spark-rbac.yml`).
- **Configuración:** todas las variables salen de ConfigMaps; el repositorio no contiene credenciales.

## Estructura

```
k8s/        manifiestos YAML (namespace, ConfigMaps, Kafka, tópico, RBAC, Spark, productor)
producer/   productor de eventos + Dockerfile
spark/      job de Structured Streaming + Dockerfile
docs/       evidencias de ejecución
```

## Formato del mensaje

```json
{"sensor_id": "sensor-06", "temperature": 21.34, "humidity": 36.82,
 "air_quality_index": 74, "timestamp": "2026-12-18T23:41:00.599+00:00"}
```

## Requisitos

Docker, `kubectl` y Minikube, con unos 6 GB de RAM libres para el clúster. Probado con Minikube (driver Docker) sobre WSL2.

## Despliegue paso a paso

```bash
# 1. Clúster local
minikube start --driver=docker --cpus=4 --memory=6144

# 2. Namespace y ConfigMaps
kubectl apply -f k8s/ns.yml
kubectl apply -f k8s/configmaps.yml

# 3. Kafka
kubectl apply -f k8s/service-kafka.yml
kubectl wait --for=condition=ready pod/kafka-0 -n urban-platform --timeout=180s

# 4. Tópico urban_sensors (3 particiones)
kubectl apply -f k8s/kafka-topic-job.yml
kubectl wait --for=condition=complete job/create-topic -n urban-platform --timeout=180s

# 5. Imágenes (se cargan en el Docker interno de Minikube)
docker build -t urban-producer:1.0 producer/
docker build -t urban-spark:1.0 spark/
minikube image load urban-producer:1.0
minikube image load urban-spark:1.0

# 6. Spark y productor
kubectl apply -f k8s/spark-rbac.yml
kubectl apply -f k8s/spark.yml
kubectl apply -f k8s/producer-deployment.yml
```

## Verificación

```bash
kubectl get pods -n urban-platform
kubectl logs deploy/sensor-producer -n urban-platform --tail=10
kubectl logs deploy/spark-driver -n urban-platform --tail=80 | grep -A 15 "Micro-batch"

# Interfaz web de Spark: http://localhost:4040
kubectl port-forward deploy/spark-driver 4040:4040 -n urban-platform
```

Cuando todo funciona hay 6 pods: `kafka-0`, `sensor-producer`, `spark-driver`, dos executors (`urban-sensors-streaming-...-exec-N`) y `create-topic` en `Completed`.

## Procesamiento en Spark

- **Parseo y limpieza:** el JSON se convierte en columnas y se descartan registros con `sensor_id`, `temperature`, `air_quality_index` o `timestamp` nulos.
- **Ventana:** tumbling de 1 minuto sobre el timestamp del evento.
- **Watermark:** 30 segundos para tolerar datos tardíos.
- **Agregación por `sensor_id`:** promedio de temperatura, promedio de calidad del aire y cantidad de lecturas.
- **Salida:** modo `update`; cada micro-batch (cada 10 s) imprime en los logs del driver las ventanas que cambiaron.
- **Checkpoint:** en un PVC compartido entre driver y executors.

## Evidencias

Ejecución real del 19/12/2026. Los archivos completos están en `docs/evidencias/`.

### Tópico con 3 particiones

```
Created topic urban_sensors.
Topic: urban_sensors  PartitionCount: 3  ReplicationFactor: 1
  Partition: 0  Leader: 1  Replicas: 1  Isr: 1
  Partition: 1  Leader: 1  Replicas: 1  Isr: 1
  Partition: 2  Leader: 1  Replicas: 1  Isr: 1
```

### El productor envía mensajes

```
2026-12-18 23:41:00,599 INFO enviado {"sensor_id": "sensor-06", "temperature": 21.34, "humidity": 36.82, "air_quality_index": 74, "timestamp": "2026-12-18T23:41:00.599+00:00"}
2026-12-18 23:41:00,600 INFO enviado {"sensor_id": "sensor-07", "temperature": 29.01, "humidity": 81.95, "air_quality_index": 104, "timestamp": "2026-12-18T23:41:00.600+00:00"}
```

### Spark procesa los datos de Kafka (ventanas de 1 minuto)

La ventana de las 01:24 se actualiza entre batches (4 lecturas, luego 9) mientras sigue abierta:

```
=== Micro-batch 105 ===
+-------------------+-------------------+---------+---------------+---------------------+--------+
|window_start       |window_end         |sensor_id|avg_temperature|avg_air_quality_index|readings|
+-------------------+-------------------+---------+---------------+---------------------+--------+
|2026-12-19 01:24:00|2026-12-19 01:25:00|sensor-01|18.12          |85.78                |9       |
|2026-12-19 01:24:00|2026-12-19 01:25:00|sensor-02|24.34          |59.67                |9       |
|2026-12-19 01:24:00|2026-12-19 01:25:00|sensor-03|21.38          |107.56               |9       |
...
```

Una ventana cerrada, con 58 o 59 lecturas por sensor (un envío por segundo):

```
|2026-12-19 01:22:00|2026-12-19 01:23:00|sensor-01|21.7           |107.69               |58      |
|2026-12-19 01:22:00|2026-12-19 01:23:00|sensor-02|23.38          |100.57               |58      |
```

## Limitaciones

Es un entorno de laboratorio: un solo broker (factor de replicación 1), sin TLS ni autenticación, y checkpoint en un volumen `ReadWriteOnce` que requiere un clúster de un solo nodo.

## Limpieza

```bash
kubectl delete namespace urban-platform
minikube stop
```
