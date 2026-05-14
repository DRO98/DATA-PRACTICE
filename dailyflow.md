
# Práctica creativa — Guía operativa (Docker, K8s, Airflow, MLflow)

## 2. Qué probar en Airflow y MLflow (verificación rápida)

### Airflow (navegador + terminal opcional)

**Navegador:** http://localhost:8088  

- **Usuario / contraseña:** `admin` / `admin`

**Terminal (opcional):**

```bash
cd ~/practica_creativa
docker compose -p practica_airflow -f docker-compose.airflow.yml exec airflow-scheduler airflow dags list
docker compose -p practica_airflow -f docker-compose.airflow.yml logs airflow-scheduler --tail 80
```

### MLflow (navegador)

**Navegador:** http://localhost:5002  

- Tras **una ejecución exitosa del DAG** (o un `lakehouse-train` con variable `MLFLOW_TRACKING_URI=http://mlflow:5000`), entra en **Experiments**.
- Debe existir un experimento con runs (por ejemplo métricas **`auc`**, **`accuracy`** y parámetros **`spark_version`**, **`flights_table`** si el código llegó a loguear contra MLflow).
- Abre un **Run** y revisa **Metrics** y **Parameters**.


## 3. Día de la práctica — arranque desde cero (Docker en tu máquina / VM)

### Orden de comandos (recomendado)

```bash
newgrp docker   # solo si tu usuario usa el grupo docker
cd ~/practica_creativa

# Limpiar dependencias construidas
docker builder prune -a -f

# Limpiar toda la caché, redes y contenedores sobrantes 
docker system prune -f

# Y si sigue sin ser suficiente, limpiar TODAS las imágenes no usadas por contenedores activos:
docker system prune -a -f

docker system prune -a --volumes -f

# 2) Levantar todo el escenario big data
docker compose up -d
docker compose -f docker-compose.airflow.yml up -d

# 3) Esperar a que los contenedores “one-shot” terminen bien (lakehouse, init, etc.)
docker compose ps
docker compose logs lakehouse-setup lakehouse-train --tail 50
docker compose logs spark-streaming --tail 40
docker compose up -d spark-streaming
docker logs -f spark-streaming
docker compose -p practica_airflow -f docker-compose.airflow.yml ps
```

### Parar y limpiar (al acabar la demo)

```bash
cd ~/practica_creativa
docker compose -p practica_airflow -f docker-compose.airflow.yml down
docker compose down
# volúmenes también (borra datos locales de BBDD/MinIO/Kafka):
# docker compose down -v
```

---

## 4. URLs y credenciales (Docker, localhost)

| Qué | URL | Credenciales / notas |
|-----|-----|----------------------|
| **MinIO API** | http://localhost:9000 | `minioadmin` / `minioadmin123` |
| **MinIO Console** | http://locahost:9001 | `minioadmin` / `minioadmin123` |
| **Flask (predicción Kafka + Web)** | http://localhost:5001/flights/delays/predict_kafka 
| **Spark Master UI** | http://localhost:8081 | Sin login (maestro en `8081` mapeado desde `8080` del contenedor) |
| **Airflow** | http://localhost:8088 | `admin` / `admin` |
| **MLflow** | http://localhost:5002 | Sin usuario por defecto (UI de tracking) |
| **MongoDB** | `localhost:27017` | Sin auth en compose por defecto; BD `agile_data_science` |
| **Kafka** | `localhost:9092` | Topics: `flight-delay-ml-request`, `flight-delay-ml-response` |
| **Cassandra CQL** | `localhost:9042` | Usuario/clave por defecto del loader: `cassandra` / `cassandra` (según scripts Python) |

**Acceso remoto por SSH (ejemplo):** si entras a una VM en la nube, sueles hacer túnel para ver las UIs en tu portátil:

```bash
ssh -L 15001:localhost:5001 -L 15002:localhost:5002 -L 18088:localhost:8088 -L 19000:localhost:9000 -L 19001:localhost:9001 -L 19042:localhost:9042 -L 17017:localhost:27017 -L 19092:localhost:9092 -L 18080:localhost:8081 alejandro.cuevas@34.175.199.236

ssh -i /ruta/a/tu_clave -L 5001:localhost:5001 -L 9001:localhost:9001 -L 8088:localhost:8088 -L 5002:localhost:5002 usuario@IP_DE_LA_VM -N
```

- `http://localhost:15001` → Flask
- `http://localhost:15002` → MLflow
- `http://localhost:18088` → Airflow
- `http://localhost:19001` → MinIO Console
- `localhost:19042` → Cassandra (CQL)
- `localhost:17017` → MongoDB
- `localhost:19092` → Kafka broker


#### Cassandra
```bash
cqlsh localhost 9042
```
Dentro:
```sql
USE agile_data_science;
DESCRIBE TABLES;
SELECT * FROM flight_delay_ml_response WHERE timestamp > '2026-05-08 00:00:00' ALLOW FILTERING;
```

#### MongoDB
```bash
mongosh "mongodb://localhost:17017/agile_data_science"
```
Dentro:
```javascript
db.prediction_logs.find().limit(5)
```

#### Kafka (más fácil desde la VM)
```bash
cd ~/practica_creativa
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092
```

---

## 5. Kubernetes (GKE) — día de la práctica

### Arquitectura

Spark Standalone `--deploy-mode cluster`: el pod `spark-streaming` solo hace spark-submit; el driver (`MakePrediction`) corre dentro de un pod `spark-worker`. Modelo cargado desde MinIO (`s3a://lakehouse/models/...`).

Orden de arranque y dependencias:
```
MongoDB / Cassandra / Kafka / MinIO  →  minio-init · kafka-topics-init · cassandra-init
  →  distances-loader  →  lakehouse-setup (~2 min)  →  lakehouse-train (~10-20 min)
  →  spark-streaming (driver RUNNING en worker)  +  flask-app
```

---

### Si el cluster ya existe

```bash
gcloud config set account trabajotecweb@gmail.com
gcloud config set project practica-creativa-494708

gcloud container clusters get-credentials practica-bigdata-clu \
  --zone=europe-southwest1-b \
  --project=practica-creativa-494708

cd ~/practica_creativa
kubectl get nodes        # debe mostrar 2 nodos Ready
kubectl get pods -n bigdata   # ver qué está corriendo
```

---

### Si el cluster NO existe — procedimiento completo de examen

> Las imágenes ya están en GCR de sesiones anteriores. No hace falta rebuild.

#### 1. Crear el cluster (~5 min)

```bash
gcloud config set account trabajotecweb@gmail.com
gcloud config set project practica-creativa-494708

gcloud container clusters create practica-bigdata-clu \
  --zone=europe-southwest1-b \
  --num-nodes=2 \
  --machine-type=e2-standard-4 \
  --disk-size=70GB \
  --project=practica-creativa-494708

# Esperar hasta STATUS = RUNNING
gcloud container clusters list --project=practica-creativa-494708
```

#### 2. Conectar kubectl

```bash
gcloud container clusters get-credentials practica-bigdata-clu \
  --zone=europe-southwest1-b \
  --project=practica-creativa-494708

cd ~/practica_creativa
kubectl get nodes   # 2 nodos en Ready
```

#### 3. Namespace y ConfigMaps

```bash
kubectl create namespace bigdata --dry-run=client -o yaml | kubectl apply -f -

# Script de carga (admite --dry-run, es pequeño)
kubectl create configmap distances-script \
  --from-file=load_distances_to_cassandra.py=resources/load_distances_to_cassandra.py \
  -n bigdata --dry-run=client -o yaml | kubectl apply -f -

# Datos de distancias — SIN --dry-run (fichero > 262 KB, superaría el límite de anotación)
kubectl delete configmap distances-data -n bigdata --ignore-not-found
kubectl create configmap distances-data \
  --from-file=origin_dest_distances.jsonl=data/origin_dest_distances.jsonl \
  -n bigdata
```

#### 4. Desplegar todo

```bash
kubectl apply -f k8s-manifests.yaml
kubectl get pods -n bigdata -w   # seguir el arranque en tiempo real
```

#### 5. Monitorizar el arranque en orden

**StatefulSets listos (~3-5 min)**
```bash
kubectl get statefulsets -n bigdata
# Esperar: cassandra-0, kafka-0, minio-0, mongodb-0 → Running 1/1
```

**Jobs de init completos (~5-10 min)**
```bash
kubectl get jobs -n bigdata
# minio-init, kafka-topics-init, cassandra-init, distances-loader → Complete
# Si alguno falla:
kubectl logs -f job/cassandra-init -n bigdata
kubectl logs -f job/distances-loader -n bigdata
```

**lakehouse-setup (~2 min)**
```bash
kubectl logs -f job/lakehouse-setup -n bigdata
# Termina con: ✅ Punto 1 completado
```

**lakehouse-train (~10-20 min) ← el más lento**
```bash
kubectl logs -f job/lakehouse-train -n bigdata
# Termina con: ✅ Modelo guardado en MinIO
```

**spark-streaming — driver RUNNING**
```bash
kubectl logs -f deployment/spark-streaming -n bigdata
# Línea clave: [HH:MM:SS] Driver state: RUNNING  (se repite cada 30 s → OK)
```

> spark-streaming tiene un init container que espera el modelo en MinIO hasta 15 min. Si lakehouse-train tarda más, el pod se reinicia solo y vuelve a esperar — no es error.

#### 6. Comprobación final

```bash
kubectl get jobs -n bigdata      # todos Complete
kubectl get pods -n bigdata      # todos Running, 0 reinicios en spark-streaming
kubectl get svc flask-app -n bigdata   # anotar la EXTERNAL-IP
```

---

### URLs de los servicios en K8s

| Servicio | Cómo acceder | URL |
|---|---|---|
| **Flask — predicción** | IP externa directa | `http://<EXTERNAL-IP>/flights/delays/predict_kafka` |
| **Spark Master UI** | Port-forward | `kubectl port-forward -n bigdata svc/spark-master 18080:8080` → http://localhost:18080 |
| **MinIO Console** | Port-forward | `kubectl port-forward -n bigdata svc/minio 9001:9001` → http://localhost:9001 (minioadmin / minioadmin123) |
| **Spark Worker UI** | Port-forward al pod | `kubectl port-forward -n bigdata pod/<NOMBRE_WORKER> 18081:8081` → http://localhost:18081 |

```bash
# Obtener nombre del pod worker para el port-forward:
kubectl get pods -n bigdata -l app=spark-worker
```

---

### Verificar datos en Cassandra y MongoDB

```bash
kubectl exec -it statefulset/cassandra -n bigdata -- cqlsh cassandra 9042
```
```sql
USE agile_data_science;
SELECT COUNT(*) FROM origin_dest_distances;
SELECT uuid, origin, dest, carrier, depdelay, prediction, timestamp
  FROM flight_delay_ml_response LIMIT 10;
exit
```

```bash
kubectl exec -it statefulset/mongodb -n bigdata -- mongosh
```
```javascript
use agile_data_science
db.prediction_logs.countDocuments()
db.prediction_logs.find().sort({Timestamp:-1}).limit(5)
exit
```

---

### Diagnóstico — spark-streaming en crash loop

Si el pod tiene muchos RESTARTS y el driver se queda en SUBMITTED:

```bash
# 1. Parar el pod
kubectl scale deployment spark-streaming --replicas=0 -n bigdata

# 2. Matar todos los drivers acumulados (zombis)
kubectl exec -n bigdata deployment/spark-master -- sh -c '
  MASTER_IP=$SPARK_LOCAL_IP
  for id in $(curl -s "http://${MASTER_IP}:8080/json/" | python3 -c "
import sys, json
d = json.load(sys.stdin)
for x in d.get(\"activedrivers\", []): print(x[\"id\"])
"); do
    curl -s -X POST "http://${MASTER_IP}:6066/v1/submissions/kill/$id" > /dev/null
  done
  echo "Drivers cancelados."
'

# 3. Volver a levantar — el driver irá RUNNING en segundos
kubectl scale deployment spark-streaming --replicas=1 -n bigdata
kubectl logs -f deployment/spark-streaming -n bigdata
```

---

### (Solo si cambiaron imágenes) Build y push a GCR

```bash
cd ~/practica_creativa
gcloud auth configure-docker

docker build -t gcr.io/practica-creativa-494708/spark-worker:latest -f spark-worker.Dockerfile .
docker push gcr.io/practica-creativa-494708/spark-worker:latest

docker build -t gcr.io/practica-creativa-494708/spark-streaming:latest -f spark-streaming.Dockerfile .
docker push gcr.io/practica-creativa-494708/spark-streaming:latest

docker build -t gcr.io/practica-creativa-494708/lakehouse:latest -f lakehouse.Dockerfile .
docker push gcr.io/practica-creativa-494708/lakehouse:latest

docker build -t gcr.io/practica-creativa-494708/flask-app:latest -f flask.Dockerfile .
docker push gcr.io/practica-creativa-494708/flask-app:latest
```

Tras el push, reiniciar los deployments afectados:
```bash
kubectl rollout restart deployment/spark-streaming deployment/spark-worker deployment/flask-app -n bigdata
```

---

### Para consumir lo mínimo posible

```bash
gcloud container clusters list --project=practica-creativa-494708
gcloud compute instances list --project=practica-creativa-494708
```

1. **GKE — máximo ahorro**: borrar el cluster (borra nodos, PVCs y datos).
   ```bash
   gcloud container clusters delete practica-bigdata-clu \
     --zone=europe-southwest1-b \
     --project=practica-creativa-494708
   ```
   Al volver, seguir desde "Si el cluster NO existe".

2. **VM de Compute Engine** (si trabajas por SSH en una VM aparte):
   ```bash
   # Parar (ahorra cómputo, el disco sigue costando)
   gcloud compute instances stop practica-bigdata \
     --zone=europe-southwest1-b --project=practica-creativa-494708
   # Arrancar de nuevo
   gcloud compute instances start practica-bigdata \
     --zone=europe-southwest1-b --project=practica-creativa-494708
   ```

3. **IPs y LoadBalancer**: al borrar el cluster la IP externa de Flask cambia. Es normal, usar la nueva IP.

4. **Docker en local**: `docker compose down` (con `-v` para borrar datos de BBDD/MinIO).





