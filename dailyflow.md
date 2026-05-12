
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
ssh -L 15001:localhost:5001 -L 15002:localhost:5002 -L 18088:localhost:8088 -L 19000:localhost:9000 -L 19001:localhost:9001 -L 19042:localhost:9042 -L 17017:localhost:27017 -L 19092:localhost:9092 alejandro.cuevas@34.175.228.195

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
db.flight_delay_ml_response.find().limit(5)
```

#### Kafka (más fácil desde la VM)
```bash
cd ~/practica_creativa
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092
```

---

## 5. Kubernetes (GKE) — día de la práctica

**Si el cluster ya existe:**

gcloud config set account trabajotecweb@gmail.com
gcloud config set project practica-creativa-494708

gcloud container clusters get-credentials practica-bigdata-clu \
  --zone=europe-southwest1-b \
  --project practica-creativa-494708

cd ~/practica_creativa
kubectl get nodes

**Si el cluster no existe:**

gcloud container clusters create practica-bigdata-clu \
  --zone=europe-southwest1-b \
  --num-nodes=2 \
  --machine-type=e2-standard-4 \
  --disk-size=50GB \
  --project=practica-creativa-494708

Luego:

kubectl create namespace bigdata --dry-run=client -o yaml | kubectl apply -f -

kubectl create configmap distances-script \
  --from-file=resources/load_distances_to_cassandra.py \
  -n bigdata --dry-run=client -o yaml | kubectl apply -f -

kubectl delete configmap distances-data -n bigdata --ignore-not-found

kubectl create configmap distances-data \
  --from-file=origin_dest_distances.jsonl=data/origin_dest_distances.jsonl \
  -n bigdata

kubectl apply -f k8s-manifests.yaml
kubectl get pods -n bigdata -w


**Cuando lakehouse-train esté Complete:**

kubectl rollout restart deployment/spark-streaming -n bigdata
kubectl rollout status deployment/spark-streaming -n bigdata

**Comprobación final:**

kubectl get jobs -n bigdata
kubectl get pods -n bigdata
kubectl get svc flask-app -n bigdata

**Para ver cada uno** En la VM:


kubectl port-forward -n bigdata svc/minio 9001:9001

gcloud compute ssh practica-bigdata \
  --zone=europe-southwest1-b \
  --project=practica-creativa-494708 \
  -- -L 8080:localhost:8080 -L 18081:localhost:18081 -L 18080:localhost:18080

contra-upm

kubectl port-forward -n bigdata svc/spark-master 18080:8080

kubectl get pods -n bigdata -l app=spark-worker

kubectl port-forward -n bigdata pod/NOMBRE_WORKER 18081:8081

kubectl exec -it deployment/cassandra -n bigdata -- cqlsh cassandra 9042

USE agile_data_science;
DESCRIBE TABLES;

SELECT COUNT(*) FROM origin_dest_distances;

SELECT uuid, origin, dest, carrier, depdelay, prediction, timestamp
FROM flight_delay_ml_response
LIMIT 10;

exit


kubectl exec -it deployment/mongodb -n bigdata -- mongosh

use agile_data_science
db.flight_delay_ml_response.countDocuments()
db.flight_delay_ml_response.find().sort({Timestamp:-1}).limit(5)
exit



### Para consumir lo mínimo posible

gcloud config get-value project -> Proyecto (TU_PROYECTO)  
gcloud container clusters list -> NOMBRE_DEL_CLUSTER, ZONA
gcloud compute instances list -- -> VM

1. **GKE (lo importante)**  
   - **Máximo ahorro:** borrar el **clúster** cuando no lo necesites. Al volver, creas otro clúster y vuelves a desplegar (`kubectl apply`, Jobs, imágenes en registry si las mantienes).  
     ```bash
     gcloud container clusters delete NOMBRE_DEL_CLUSTER --zone ZONA --project TU_PROYECTO
     gcloud container clusters delete practica-bigdata-clu \
      --zone=europe-southwest1-b \
      --project=practica-creativa-494708
     ```  
  
2. **VM de Compute Engine** (si trabajas por SSH en una VM aparte)  
   - **Parar** la instancia: dejas de pagar casi todo el cómputo; **sí** sueles seguir pagando el **disco** del boot disk.  
     ```bash
     gcloud compute instances stop NOMBRE_VM --zone ZONA --project TU_PROYECTO
     gcloud compute instances stop practica-bigdata --zone europe-southwest1-b --project practica-creativa-494708
     ```  
   - Para arrancar de nuevo: `gcloud compute instances start ...`.
   gcloud compute instances start practica-bigdata --zone europe-southwest1-b --project practica-creativa-494708

3. **IPs y LoadBalancer**  
   - Al borrar el Service `LoadBalancer` o el cluster, la **IP externa de Flask cambia** la próxima vez (salvo que configures IP estática reservada y la asocies al Service, nivel avanzado). Es normal: no es un error, hay que usar la **nueva IP**.

4. **Docker en local**  
   - `docker compose down` (y el de Airflow). Con `-v` borras datos locales de BBDD/MinIO.





