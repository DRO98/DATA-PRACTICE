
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
| **MinIO Console** | http://localhost:9001 | `minioadmin` / `minioadmin123` |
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
cqlsh localhost 19042
```
Dentro:
```sql
USE agile_data_science;
DESCRIBE TABLES;
SELECT * FROM flight_delay_ml_response LIMIT 5;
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

Asume que el clúster **ya está desplegado** (namespace `bigdata`, manifiestos aplicados al menos una vez). El Service `flask-app` es **LoadBalancer**; el resto suele ser **ClusterIP** (solo dentro del clúster).

1. **Conectar `kubectl` al clúster** (ajusta nombre, zona y proyecto):

```bash
gcloud container clusters get-credentials NOMBRE_DEL_CLUSTER --zone ZONA --project TU_PROYECTO_GCP
```

2. **Estado del stack:**

```bash
kubectl get pods -n bigdata
kubectl get jobs -n bigdata
```

3. **Demo en navegador (Flask):**

```bash
kubectl get svc flask-app -n bigdata
```

Abre `http://<EXTERNAL-IP>/flights/delays/predict_kafka` cuando la columna **EXTERNAL-IP** deje de ser `<pending>` (puerto 80 del Service → **5001** del contenedor, igual que `predict_flask.py` / Docker Compose).

4. **Si el streaming va mal** (`CrashLoopBackOff`, modelo nuevo en MinIO, etc.):

```bash
kubectl rollout restart deployment/spark-streaming -n bigdata
kubectl logs -n bigdata deployment/spark-streaming --tail=80
kubectl describe pod -n bigdata -l app=spark-streaming
```

5. **Solo si has cambiado `k8s-manifests.yaml` o quieres re-sincronizar recursos:**

```bash
cd ~/practica_creativa
kubectl apply -f k8s-manifests.yaml
```

### Parar y quitar el stack en Kubernetes (equivalente a `docker compose down`)

Borra los recursos definidos en `k8s-manifests.yaml` (Deployments, Services, Jobs, ConfigMaps del archivo, Namespace `bigdata`, etc.):

```bash
cd ~/practica_creativa
kubectl delete -f k8s-manifests.yaml --ignore-not-found
```

Si algo queda huérfano o prefieres vaciar todo el namespace de una vez:

```bash
kubectl delete namespace bigdata --ignore-not-found
```


### Opcional: desplegar desde cero o recuperar un clúster nuevo

Usa esto **solo** si es la primera vez en ese clúster, cambiaste imágenes en el registry, o necesitas re-ejecutar Jobs cuya plantilla cambió (Kubernetes no deja mutar ciertos Jobs: hay que borrarlos antes). Ajusta proyecto/registry si el tuyo no es `gcr.io/practica-creativa-494708`.

```bash
cd ~/practica_creativa

docker build -f lakehouse.Dockerfile -t gcr.io/practica-creativa-494708/lakehouse:latest .
docker push gcr.io/practica-creativa-494708/lakehouse:latest

kubectl create namespace bigdata --dry-run=client -o yaml | kubectl apply -f -
kubectl create configmap distances-data \
  --from-file=data/origin_dest_distances.jsonl -n bigdata --dry-run=client -o yaml | kubectl apply -f -
kubectl create configmap distances-script \
  --from-file=resources/load_distances_to_cassandra.py -n bigdata --dry-run=client -o yaml | kubectl apply -f -

# Si existían Jobs y cambió su spec (plantilla):
kubectl delete job minio-init kafka-topics-init lakehouse-setup lakehouse-train cassandra-init distances-loader -n bigdata --ignore-not-found

kubectl apply -f k8s-manifests.yaml

kubectl get pods -n bigdata
kubectl get jobs -n bigdata
kubectl wait --for=condition=complete job/lakehouse-train -n bigdata --timeout=3600s
kubectl rollout restart deployment/spark-streaming -n bigdata
```

---

## 6. Flujo del programa — Docker Compose (`docker-compose.yml`)

Orden lógico desde que levantas el stack hasta que la predicción Kafka funciona en el navegador.

### 6.1 Inicialización de datos y mensajería

1. **MongoDB**, **Cassandra** y **Kafka** arrancan como servicios persistentes (volúmenes Docker para datos).
2. **`cassandra-init`** ejecuta el CQL de esquema (`origin_dest_distances`, `flight_delay_ml_response`, etc.).
3. **`distances-loader`** lee `data/origin_dest_distances.jsonl` y rellena **Cassandra** (`origin_dest_distances`). Flask usará esto para el campo **Distance** en cada petición.
4. **`minio-init`** crea el bucket **lakehouse** (si no existe).
5. **`kafka-init`** crea los topics **`flight-delay-ml-request`** y **`flight-delay-ml-response`**.

### 6.2 Lakehouse y modelo offline

6. **`lakehouse-setup`**: job Spark (`setup_lakehouse.py`) que escribe datos en **Iceberg sobre MinIO** (S3A).
7. **`lakehouse-train`**: job Spark (`train_spark_mllib_model.py`) que entrena con datos del lakehouse y deja el **`PipelineModel`** en el volumen montado **`./models`** (y puede subir artefactos a MinIO según el script). Ese árbol es el que consume el streaming.

### 6.3 Predicción en tiempo casi real

8. **`spark-streaming`**: `spark-submit` del JAR Scala (`MakePrediction`). Carga el modelo desde **`/app/project/models`** (montaje `./models`), **lee Kafka** (`flight-delay-ml-request`), aplica el modelo y escribe en **Mongo**, **Cassandra** y de nuevo **Kafka** (`flight-delay-ml-response`).
9. **`flask-app`**: sirve la web; en **Predict Kafka** mete **Distance** leyendo Cassandra, envía el JSON al topic de **petición**, y muestra el resultado vía **WebSocket** y/o **polling** a Mongo (`flight_delay_ml_response`).

### 6.4 Spark “clúster” UI

**`spark-master`** y **`spark-worker-*`** levantan un mini clúster Spark independiente (UI en el puerto mapeado del maestro). El job de **streaming** del práctica usa **`local[*]`** dentro de su contenedor; no depende de ese maestro para la demo Kafka, pero forma parte del escenario Big Data.

### 6.5 Airflow y MLflow (otro Compose)

**`docker-compose.airflow.yml`** (proyecto `practica_airflow`) adjunta los servicios a la red **`practica_bigdata_net`** (misma red que el stack principal). Ahí el **DAG** puede lanzar el entrenamiento (por ejemplo imagen `lakehouse`) y registrar métricas en **MLflow**. Es orquestación y tracking **aparte** del bucle Kafka en caliente.

```mermaid
flowchart TB
  subgraph init [Arranque]
    Mongo[(MongoDB)]
    Cass[(Cassandra)]
    Kafkaq[(Kafka)]
    MinIO[(MinIO)]
    Cass --> cassinit[cassandra-init]
    cassinit --> dload[distances-loader]
    Kafkaq --> kinit[kafka-init]
    MinIO --> minib[minio-init]
  end
  subgraph lake [Lakehouse offline]
    MinIO --> lhsetup[lakehouse-setup]
    lhsetup --> lhtrain[lakehouse-train]
  end
  subgraph rt [Predicción Kafka]
    lhtrain -.->|modelo ./models| stream[spark-streaming]
    Kafkaq --> stream
    stream --> Mongo
    stream --> Cass
    stream --> Kafkaq
    Flask[flask-app] --> Cass
    Flask --> Kafkaq
    Flask --> Mongo
  end
```

---

## 7. Flujo del programa — Kubernetes (`k8s-manifests.yaml`, namespace `bigdata`)

Misma **arquitectura lógica** que Docker: lakehouse en MinIO → modelo → streaming Kafka → tres sinks; Flask expone la demo. Cambia **cómo** se empaqueta: todo va en **Pods**, **Services** (DNS interno tipo `kafka`, `mongodb`, …) y **Jobs** para tareas que terminan.

### 7.1 Recursos que preparan el entorno

1. **Namespace** `bigdata` y **ConfigMap** `cassandra-init-cql` (esquema CQL).
2. **Deployments**: MongoDB, Cassandra, Kafka, MinIO (servicios internos + disco efímero/volúmenes según manifiesto).
3. **Jobs**: **`minio-init`** (bucket), **`kafka-topics-init`** (topics), **`cassandra-init`**, **`distances-loader`** (necesita ConfigMaps **`distances-data`** y **`distances-script`** si los creas con `kubectl`, como en la guía de despliegue).
4. **Jobs** **`lakehouse-setup`** y **`lakehouse-train`**: misma idea que en Compose (imagen `lakehouse`), escriben en MinIO y entrenan; el modelo esperado en MinIO puede sincronizarse al streaming.

### 7.2 Servicios largos y demo pública

5. **Deployments** opcionales Spark maestro/worker (idem Docker: UI / arquitectura docente).
6. **`spark-streaming`**: imagen propia + **`spark-submit`**; **initContainers**: esperar Kafka, **sembrar modelo** desde la imagen al volumen (evita directorio vacío), **sincronizar desde MinIO** si hay modelo nuevo. El contenedor escribe en Mongo, Cassandra y Kafka igual que en Scala local.
7. **`flask-app`**: **Service tipo LoadBalancer** para abrir la web por IP externa; dentro del clúster habla con **`kafka`**, **`mongodb`**, **`cassandra`** por nombre de Service.

### 7.3 Diferencias prácticas respecto a Docker

| Aspecto | Docker Compose | Kubernetes |
|--------|----------------|------------|
| Red | Red bridge (`practica_bigdata_net`) | DNS del cluster (`servicio.namespace`) |
| Datos locales | Volúmenes nombrados en el host | PVC / `emptyDir` / disco del nodo según YAML |
| Init | `depends_on`, `service_completed_successfully` | **InitContainers** + **Jobs** |
| Modelo streaming | Carpeta `./models` montada | Volumen + **seed desde imagen** + opcional **MinIO** |
| Flask público | `localhost:5001` | **LoadBalancer** → IP externa puerto 80 → pod **5001** |
| Bajar todo | `docker compose down` (`-v` opcional) | `kubectl delete -f k8s-manifests.yaml` o `delete namespace bigdata` |

```mermaid
flowchart TB
  subgraph kjobs [Jobs K8s]
    mini[minio-init]
    kt[kafka-topics-init]
    ci[cassandra-init]
    dl[distances-loader]
    ls[lakehouse-setup]
    lt[lakehouse-train]
    mini --> kt
    ci --> dl
    ls --> lt
  end
  subgraph kdep [Deployments]
    Mongo[(MongoDB)]
    Cass[(Cassandra)]
    K[Kafka]
    MIO[(MinIO)]
    SS[spark-streaming]
    F[flask-app LB]
  end
  MIO --> ls
  lt -.->|MinIO / volumen| SS
  K --> SS
  SS --> Mongo
  SS --> Cass
  SS --> K
  F --> K
  F --> Mongo
  F --> Cass
```

---

## 8. Notas operativas

- Si **`df -h`** muestra el disco casi lleno, Docker/Spark pueden fallar sin un error claro: libera espacio o ejecuta `docker builder prune -f` / `docker system prune` con cuidado (no borres lo que aún necesites).

---

## 9. Archivos clave del repositorio

| Archivo | Para qué sirve |
|---------|----------------|
| `docker-compose.yml` | Stack principal (MinIO, lakehouse, Kafka, Cassandra, Mongo, Flask, Spark). |
| `docker-compose.airflow.yml` | Airflow + Postgres + MLflow (proyecto Compose `practica_airflow`). |
| `k8s-manifests.yaml` | Despliegue GKE namespace `bigdata`. |
| `lakehouse.Dockerfile` | Imagen setup/train Iceberg (K8s Job y base para train vía Airflow). |
| `spark-streaming.Dockerfile` | Imagen del job de streaming. |
| `airflow/dags/train_lakehouse_dag.py` | DAG que lanza el contenedor `lakehouse-train` vía DockerOperator. |
| `resources/setup_lakehouse.py` | Carga inicial al lakehouse. |
| `resources/train_spark_mllib_model.py` | Entrenamiento + opcional MLflow si `MLFLOW_TRACKING_URI` está definida. |
| `resources/web/predict_flask.py` | Flask + Kafka + WebSockets. |
| `resources/web/predict_utils.py` | Lectura de distancias en Cassandra. |
| `flight_prediction/.../MakePrediction.scala` | Streaming: Kafka, Mongo, Cassandra. |

---

## 10. Varios días sin usar la práctica (coste en GCP)

Lo que suele **facturarse** en este tipo de montaje: **máquinas encendidas** (nodos del clúster GKE y/o tu VM), **discos** persistentes, a veces **IPs estáticas reservadas** sin usar, y almacenamiento de **imágenes** en el registry. Borrar solo recursos “dentro” del cluster **no apaga los nodos**: siguen consumiendo.

### Para consumir lo mínimo posible

gcloud config get-value project -> Proyecto (TU_PROYECTO)  
gcloud container clusters list -> NOMBRE_DEL_CLUSTER, ZONA
gcloud compute instances list -- -> VM

1. **GKE (lo importante)**  
   - **Máximo ahorro:** borrar el **clúster** cuando no lo necesites. Al volver, creas otro clúster y vuelves a desplegar (`kubectl apply`, Jobs, imágenes en registry si las mantienes).  
     ```bash
     gcloud container clusters delete NOMBRE_DEL_CLUSTER --zone ZONA --project TU_PROYECTO
     gcloud container clusters delete practica-bigdata-cluster --zone europe-southwest1-b --project practica-creativa-494708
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

### Al volver a usarlo (orden mental)

1. **Arrancar** la VM (si la habías parado).  
2. **`gcloud container clusters get-credentials ...`** si el cluster ya existe; si **lo borraste**, crea el cluster y luego `get-credentials`.  
3. **`kubectl apply -f k8s-manifests.yaml`** (y ConfigMaps de distancias si tu guía los crea aparte), esperar Jobs / pods como en la sección 5.  
4. **Nueva URL de la demo:**  
   ```bash
   kubectl get svc flask-app -n bigdata
   ```  





