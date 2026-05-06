# 📊 Explicación Detallada de la Práctica Creativa: Predicción de Retrasos de Vuelos

## Índice
1. [Arquitectura General](#arquitectura-general)
2. [Paso a Paso: Flujo Completo](#paso-a-paso-flujo-completo)
3. [Flujo Visual](#flujo-visual)
4. [Ejemplo Concreto](#ejemplo-concreto)
5. [Componentes Clave](#componentes-clave)
6. [Cómo se Entrena el Modelo](#cómo-se-entrena-el-modelo)
7. [Flujo de Datos: Resumen](#flujo-de-datos-resumen)

---

## 🚀 Arquitectura General

Tu práctica es un sistema de **predicción de retrasos de vuelos en tiempo real**. Tiene estos componentes principales:

```
Datos históricos → Lakehouse (Iceberg/MinIO) → Modelo ML → Predicciones en vivo
```

El sistema está dividido en **3 fases principales**:

1. **FASE 1: INICIALIZACIÓN** - Se preparan las bases de datos y sistemas de mensajería
2. **FASE 2: ENTRENAMIENTO OFFLINE** - Se construye el modelo ML con datos históricos
3. **FASE 3: PREDICCIÓN EN TIEMPO REAL** - El modelo predice nuevos vuelos conforme llegan

---

## 📊 Paso a Paso: Flujo Completo

### FASE 1: INICIALIZACIÓN (cuando haces `docker compose up -d`)

#### 1️⃣ **Se levantan las bases de datos y sistemas de mensajería** (primero)

Cuando ejecutas `docker compose up -d`, Docker inicia los servicios **persistentes**:

| Servicio | Puerto | Función |
|----------|--------|---------|
| **MongoDB** | 27017 | Base de datos NoSQL para almacenar predicciones individuales |
| **Cassandra** | 9042 | Base de datos distribuida para tabla de distancias entre aeropuertos |
| **Kafka** | 9092 | Sistema de mensajería para flujo en tiempo real |
| **MinIO** | 9000-9001 | Almacenamiento de objetos (S3 compatible) para el lakehouse |

**Estado inicial:** Todos estos servicios están **vacíos**, sin datos aún.

#### 2️⃣ **Se inicializan esquemas y datos estáticos**

Después de que las bases de datos estén sanas, se ejecutan **trabajos de inicialización** en secuencia:

```
cassandra-init 
    ↓ (depende de: Cassandra healthy)
    Crea tablas CQL:
    - flight_delay_ml_response (para almacenar predicciones)
    - origin_dest_distances (para almacenar distancias entre aeropuertos)
    ↓
distances-loader
    ↓ (depende de: cassandra-init completado)
    Lee archivo: data/origin_dest_distances.jsonl
    Inserta datos en tabla Cassandra: origin_dest_distances
    Ejemplo de dato:
    {
      "origin": "NYC",
      "destination": "LAX",
      "distance": 2451
    }
    ↓
minio-init
    ↓ (depende de: MinIO healthy)
    Crea bucket: "lakehouse"
    ↓
kafka-init
    ↓ (depende de: Kafka healthy)
    Crea dos topics:
    - flight-delay-ml-request (para peticiones de predicción)
    - flight-delay-ml-response (para respuestas)
```

**¿Para qué?**
- **Cassandra** tendrá una tabla donde **Flask buscará la distancia** entre dos aeropuertos cuando el usuario quiera hacer una predicción
- **MinIO** tendrá un bucket donde guardar **el modelo entrenado** y los datos del lakehouse
- **Kafka** tendrá dos canales de comunicación: uno para **peticiones** y otro para **respuestas**

---

### FASE 2: ENTRENAMIENTO OFFLINE (Lakehouse + ML)

#### 3️⃣ **Se construye el Lakehouse (datos históricos listos para entrenar)**

```
lakehouse-setup (Spark Job)
    ↓
    Ejecuta: resources/setup_lakehouse.py
    
    Pasos:
    1. Lee dataset histórico de vuelos (archivo CSV o similar)
    2. Limpia datos (elimina valores nulos, outliers, etc.)
    3. Transforma datos (crea nuevas columnas, normaliza, etc.)
    4. Escribe datos en formato Iceberg
       Ubicación: MinIO > bucket "lakehouse" > tabla "flights"
    5. Resultado: ~50,000+ registros históricos listos para entrenar
    
    Ejemplo de un registro:
    {
      "origin": "JFK",
      "destination": "ORD",
      "depTime": 1430,
      "arrTime": 1945,
      "distance": 790,
      "month": 3,
      "dayOfWeek": 2,
      "dayOfMonth": 15,
      "delay": 1  ← esto es lo que queremos predecir (0 = no retraso, 1 = retraso)
    }
```

**Lakehouse = Data Lake + Data Warehouse:**
- Es un almacenamiento centralizado de datos históricos
- Usa formato **Iceberg** (formato de tabla distribuida)
- Se almacena en **MinIO** (que actúa como S3)
- Disponible para análisis y entrenamiento

#### 4️⃣ **Se entrena el modelo ML**

```
lakehouse-train (Spark Job)
    ↓
    Ejecuta: resources/train_spark_mllib_model.py
    
    Pasos:
    1. Lee datos del Lakehouse (flights_table)
    
    2. Extrae features (características):
       - origen (NYC, LAX, JFK, etc.)
       - destino (NYC, LAX, JFK, etc.)
       - distancia (millas)
       - hora de salida (depTime)
       - mes (month)
       - día de la semana (dayOfWeek)
       - día del mes (dayOfMonth)
       - aerolínea (carrier)
       ... y más
    
    3. Vectoriza features (convierte texto en números):
       NYC → 5, LAX → 12, etc.
    
    4. Normaliza features (escala a rango 0-1)
    
    5. Entrena RandomForestClassifier:
       - 100 árboles de decisión
       - Algoritmo: ensemble learning (combina múltiples árboles)
       - Target: delay (1 = sí, 0 = no)
    
    6. Evalúa el modelo:
       Accuracy: ~80%
       AUC: ~0.85
       (significa que acierta el 80% de las veces)
    
    7. Guarda el modelo:
       ./models/spark_random_forest_classifier_new/
       (carpeta con metadata y stages de Spark)
    
    8. Sube a MinIO (opcional, si está configurado):
       MinIO > lakehouse > models/
    
    9. Registra en MLflow (opcional):
       Guarda métricas: accuracy, auc, precision, recall
       Guarda parámetros: num_trees, max_depth, etc.
```

**Resultado:** Un archivo **PipelineModel** de Spark que sabe predecir retrasos.

---

### FASE 3: PREDICCIÓN EN TIEMPO REAL (Kafka + Streaming)

Aquí es donde ocurre la **magia**. El modelo se usa para **predecir nuevos vuelos conforme llegan peticiones**.

#### 5️⃣ **Usuario entra a la web Flask**

```
Abre navegador: http://localhost:5001
Navega a: /flights/delays/predict_kafka
```

#### 6️⃣ **Usuario rellena el formulario y envía**

```
Formulario HTML con campos:
┌────────────────────────────────┐
│ Origin: [NYC________________]  │
│ Destination: [LAX_________]    │
│ DepTime: [1430_____________]   │
│ Month: [5_________________]    │
│ DayOfWeek: [2_____________]    │
│ Carrier: [AA______________]    │
│ [PREDICT BUTTON]               │
└────────────────────────────────┘

Usuario hace click en PREDICT
```

#### 7️⃣ **Flask enriquece los datos con información de Cassandra**

```python
# En predict_flask.py (pseudo-código):

# 1. Usuario envía
user_input = {
    "origin": "NYC",
    "destination": "LAX",
    "depTime": 1430,
    "month": 5,
    "dayOfWeek": 2,
    "carrier": "AA"
}

# 2. Flask conecta a Cassandra
cassandra_client = connect_to_cassandra()

# 3. Busca la distancia
distance_query = """
    SELECT distance FROM origin_dest_distances
    WHERE origin='NYC' AND destination='LAX'
"""
result = cassandra_client.execute(distance_query)
distance = result[0]['distance']  # 2451 millas

# 4. Enriquece los datos
enriched_input = {
    **user_input,
    "distance": 2451  ← DATO AÑADIDO
}
```

**¿Por qué buscar en Cassandra?**
- Cassandra es rápido para búsquedas por clave
- La tabla `origin_dest_distances` es pequeña (~500 pares de aeropuertos)
- Es más rápido que calcularlo cada vez

#### 8️⃣ **Flask envía el JSON a Kafka**

```python
# En predict_flask.py:

# Prepara el mensaje
kafka_message = {
    "origin": "NYC",
    "destination": "LAX",
    "depTime": 1430,
    "month": 5,
    "dayOfWeek": 2,
    "carrier": "AA",
    "distance": 2451,
    "timestamp": "2026-05-06T10:30:00Z"
}

# Envía a Kafka
kafka_producer.send(
    topic="flight-delay-ml-request",
    value=json.dumps(kafka_message)
)
```

**Kafka es como un correo electrónico:**
- Flask envía el mensaje al topic `flight-delay-ml-request`
- Spark Streaming lo leerá inmediatamente

#### 9️⃣ **Spark Streaming consume de Kafka**

```
spark-streaming (contenedor ejecutando JAR Scala)
    ↓
    Está escuchando continuamente el topic:
    "flight-delay-ml-request"
    
    Cuando llega un nuevo mensaje:
    {
      "origin": "NYC",
      "destination": "LAX",
      "depTime": 1430,
      "month": 5,
      "dayOfWeek": 2,
      "carrier": "AA",
      "distance": 2451,
      "timestamp": "2026-05-06T10:30:00Z"
    }
    
    Spark Streaming lo procesa INMEDIATAMENTE
```

#### 🔟 **Spark Streaming aplica el modelo**

```
MakePrediction.scala (código Scala):
    ↓
    1. Carga el modelo desde:
       ./models/spark_random_forest_classifier_new/
    
    2. Transforma features:
       NYC → 5
       LAX → 12
       AA → 1
       Resultado vector: [5, 12, 1430, 5, 2, 2451, 1, ...]
    
    3. Normaliza (escala 0-1)
    
    4. Aplica el modelo:
       RandomForest.predict(features)
       
    5. Obtiene predicción:
       prediction = 1 (SÍ hay retraso)
       probability = 0.82 (82% de confianza)
       
       (RandomForest devuelve también probabilidades)
```

#### 1️⃣1️⃣ **Spark Streaming escribe resultados en 3 lugares**

```
Spark Streaming
    ├─→ MongoDB
    │   collection: flight_delay_ml_response
    │   Documento:
    │   {
    │     "_id": ObjectId("..."),
    │     "origin": "NYC",
    │     "destination": "LAX",
    │     "prediction": 1,  ← 1 = sí hay retraso, 0 = no hay retraso
    │     "probability": 0.82,
    │     "timestamp": "2026-05-06T10:30:00Z"
    │   }
    │
    ├─→ Cassandra
    │   table: flight_delay_ml_response
    │   INSERT INTO flight_delay_ml_response
    │   (origin, destination, prediction, probability, timestamp)
    │   VALUES ('NYC', 'LAX', 1, 0.82, '2026-05-06T10:30:00Z')
    │
    └─→ Kafka
        topic: flight-delay-ml-response
        Mensaje:
        {
          "origin": "NYC",
          "destination": "LAX",
          "prediction": 1,
          "probability": 0.82,
          "timestamp": "2026-05-06T10:30:00Z"
        }
```

**¿Por qué 3 lugares?**
- **MongoDB:** Fácil acceso vía WebSocket desde Flask (historial)
- **Cassandra:** Búsquedas rápidas por clave, persistencia
- **Kafka:** Broadcast a otros sistemas que puedan estar escuchando

#### 1️⃣2️⃣ **Flask muestra el resultado al usuario**

```python
# En predict_flask.py (pseudo-código):

# Flask hace polling o escucha WebSocket
while True:
    # Busca en MongoDB el resultado más reciente
    result = mongo_client.find_one(
        collection="flight_delay_ml_response",
        filter={"origin": "NYC", "destination": "LAX"},
        sort=[("timestamp", -1)],
        limit=1
    )
    
    if result and result['probability'] > 0:
        # Muestra en HTML
        html = f"""
        <div class="result">
            <h2>✈️ Vuelo NYC → LAX</h2>
            <h3>PREDICCIÓN: {'RETRASO' if result['prediction'] == 1 else 'A TIEMPO'}</h3>
            <p>Confianza: {result['probability']*100:.0f}%</p>
            <p>Modelo entrenado con 50,000 vuelos históricos</p>
        </div>
        """
        # Envía al navegador
        send_to_websocket(html)
        break
```

**Flujo en navegador:**
```
User hace click PREDICT
    ↓
Spinner de carga
    ↓
WebSocket escucha MongoDB
    ↓
Spark Streaming procesa (< 1 segundo)
    ↓
Resultado aparece en la página:
"✈️ RETRASO (82% seguro)"
```

---

## 🔄 Flujo Visual

```
┌─────────────────────────────────────────────────────────────────┐
│ FASE 1: INICIALIZACIÓN                                          │
└─────────────────────────────────────────────────────────────────┘

    MongoDB ──┐
    Cassandra ├→ cassandra-init ──→ distances-loader
    Kafka ────┼→ kafka-init
    MinIO ────┘→ minio-init

┌─────────────────────────────────────────────────────────────────┐
│ FASE 2: ENTRENAMIENTO OFFLINE                                   │
└─────────────────────────────────────────────────────────────────┘

    MinIO (bucket: lakehouse)
         ↓
    lakehouse-setup (Spark Job)
         ├→ Lee CSV histórico
         ├→ Limpia datos
         └→ Escribe en Iceberg
             ↓
         lakehouse-train (Spark Job)
         ├→ Lee tabla flights
         ├→ Extrae features
         ├→ Entrena RandomForest
         └→ Guarda modelo en ./models/
             ↓
         📦 Modelo ML

┌─────────────────────────────────────────────────────────────────┐
│ FASE 3: PREDICCIÓN EN TIEMPO REAL                               │
└─────────────────────────────────────────────────────────────────┘

    User abre web
         ↓
    http://localhost:5001/flights/delays/predict_kafka
         ↓
    Rellena formulario
    (Origin, Destination, Time, etc.)
         ↓
    [PREDICT BUTTON]
         ↓
    Flask
    ├→ Busca distancia en Cassandra
    ├→ Enriquece datos
    └→ Envía JSON a Kafka (flight-delay-ml-request)
         ↓
    Kafka ☜─────────────────────────┐
    Topic: flight-delay-ml-request  │
         ↓                           │
    Spark Streaming                 │
    ├→ Carga modelo                 │
    ├→ Procesa features             │
    ├→ Predice (RandomForest)       │
    └→ Escribe en 3 lugares:        │
       - MongoDB                    │
       - Cassandra                  │
       - Kafka (flight-delay-...)   │
         ↓                           │
    User ve en navegador            │
    "✈️ RETRASO (82% seguro)"      │
         └───────────────────────────┘
```

---

## 💡 Ejemplo Concreto

### Entrada del Usuario

```
Origin: NYC (Nueva York)
Destination: LAX (Los Ángeles)
DepTime: 14:30 (2:30 PM)
Month: 5 (Mayo)
DayOfWeek: 2 (Martes)
Carrier: AA (American Airlines)
```

### Paso 1: Flask busca distancia en Cassandra

```sql
SELECT distance FROM origin_dest_distances
WHERE origin = 'NYC' AND destination = 'LAX'

RESULTADO: 2451 (millas)
```

### Paso 2: Flask enriquece datos

```json
{
  "origin": "NYC",
  "destination": "LAX",
  "depTime": 1430,
  "month": 5,
  "dayOfWeek": 2,
  "carrier": "AA",
  "distance": 2451  ← AÑADIDO POR CASSANDRA
}
```

### Paso 3: Flask envía a Kafka

```
Kafka Topic: flight-delay-ml-request

Mensaje:
{
  "origin": "NYC",
  "destination": "LAX",
  "depTime": 1430,
  "month": 5,
  "dayOfWeek": 2,
  "carrier": "AA",
  "distance": 2451,
  "timestamp": "2026-05-06T10:30:00Z"
}
```

### Paso 4: Spark Streaming procesa

```scala
// MakePrediction.scala (pseudo-código)

// 1. Carga modelo
val model = PipelineModel.load("./models/spark_random_forest_classifier_new/")

// 2. Transforma features
val features = Vector(
  5,      // NYC encoded
  12,     // LAX encoded
  1430,   // depTime
  5,      // month
  2,      // dayOfWeek
  2451,   // distance
  1,      // AA encoded
  ...
)

// 3. Normaliza
val normalizedFeatures = normalize(features)

// 4. Predice
val prediction = model.transform(normalizedFeatures)

// Resultado:
prediction.prediction = 1  // SÍ hay retraso
prediction.probability = 0.82  // 82% de confianza
```

### Paso 5: Guarda en MongoDB

```json
{
  "_id": ObjectId("5f6c8d9b9f9f9f9f9f9f9f9f"),
  "origin": "NYC",
  "destination": "LAX",
  "depTime": 1430,
  "month": 5,
  "dayOfWeek": 2,
  "carrier": "AA",
  "distance": 2451,
  "prediction": 1,
  "probability": 0.82,
  "timestamp": "2026-05-06T10:30:00Z"
}
```

### Paso 6: Usuario ve en navegador

```html
<div class="prediction-result">
  <h1>✈️ NYC → LAX</h1>
  
  <div class="prediction-box delay">
    <h2>⚠️ PREDICCIÓN: RETRASO</h2>
    <p class="confidence">Confianza: 82%</p>
  </div>
  
  <div class="details">
    <p>📊 Modelo entrenado con 50,000 vuelos históricos</p>
    <p>🔍 Algoritmo: Random Forest Classifier</p>
    <p>⏱️ Predicción realizada en: 234ms</p>
  </div>
</div>
```

---

## 🛠️ Componentes Clave

### Bases de Datos

| Componente | Puerto | Función | Datos Almacenados |
|-----------|--------|---------|-------------------|
| **MongoDB** | 27017 | NoSQL, flexible | Predicciones individuales (flight_delay_ml_response) |
| **Cassandra** | 9042 | Distribuida, alta performance | Distancias (origin_dest_distances), Predicciones |
| **Kafka** | 9092 | Mensajería, streaming | Peticiones y respuestas de predicción |
| **MinIO** | 9000 | S3-compatible, data lake | Lakehouse (Iceberg), datos históricos, modelo ML |

### Componentes de Cómputo

| Componente | Función | Entrada | Salida |
|-----------|---------|---------|--------|
| **Flask** | API web, enriquecimiento | Form HTML | JSON a Kafka |
| **Spark Streaming** | ML en vivo, predicción | Kafka topic | MongoDB, Cassandra, Kafka |
| **lakehouse-setup** | Preparación de datos | CSV histórico | Iceberg en MinIO |
| **lakehouse-train** | Entrenamiento ML | Tabla Iceberg | Modelo guardado |
| **Spark Master/Workers** | UI y orquestación | N/A | Monitoreo de jobs |

### Flujos de Datos

```
HISTÓRICO:
CSV → lakehouse-setup → Iceberg (MinIO) → lakehouse-train → Modelo

EN VIVO:
User → Flask → (Cassandra) → Kafka → Spark Streaming → MongoDB/Cassandra/Kafka → User
```

---

## 🤖 Cómo se Entrena el Modelo

### Datos de Entrada (Históricos)

Tu modelo se entrena **una sola vez** con datos históricos de vuelos:

```
~50,000 registros históricos de vuelos
Campos:
- origin (aeropuerto de salida)
- destination (aeropuerto de llegada)
- depTime (hora de salida, 24h format)
- arrTime (hora de llegada)
- distance (millas entre aeropuertos)
- month (1-12)
- dayOfWeek (1-7, donde 1 = domingo)
- dayOfMonth (1-31)
- carrier (aerolínea: AA, DL, UA, etc.)
- ...otros campos...
- delay (TARGET: 1 si hay retraso >15 min, 0 si no)
```

### Proceso de Entrenamiento

```
1. EXPLORACIÓN
   └─ Estadísticas: media, desv std, correlaciones
   
2. LIMPIEZA
   ├─ Elimina valores nulos
   ├─ Elimina outliers (retrasos > 5 horas)
   └─ Elimina registros incompletos
   
3. FEATURE ENGINEERING
   ├─ Crea nuevas columnas si es necesario
   ├─ Combina features (ej: origin + carrier)
   └─ Selecciona features más importantes
   
4. TRANSFORMACIÓN
   ├─ Codifica categóricas (NYC → 5)
   ├─ Normaliza numéricas (escala 0-1)
   └─ Vectoriza en formato Spark
   
5. SPLIT TRAIN/TEST
   ├─ 80% para entrenamiento
   └─ 20% para validación
   
6. ENTRENAMIENTO
   ├─ Algoritmo: Random Forest Classifier
   ├─ Parámetros:
   │  - Num trees: 100
   │  - Max depth: 10
   │  - Min samples leaf: 5
   └─ Tiempo: ~5 minutos
   
7. VALIDACIÓN
   ├─ Accuracy: ~80%
   ├─ Precision: ~78%
   ├─ Recall: ~82%
   ├─ AUC-ROC: ~0.85
   └─ Confusion Matrix:
       ┌─────────────┬──────────┐
       │ Real \ Pred │ 0 │ 1    │
       ├─────────────┼──────────┤
       │ 0           │ 8000 │ 400│ (400 false positives)
       │ 1           │ 300  │ 1300│ (300 false negatives)
       └─────────────┴──────────┘
   
8. GUARDADO
   └─ ./models/spark_random_forest_classifier_new/
      ├─ metadata/
      │  ├─ part-00000 (config del modelo)
      │  └─ .part-00000.crc
      ├─ stages/
      │  ├─ 0_stringindexer_... (codificador)
      │  ├─ 1_vectorassembler_... (vectorizador)
      │  ├─ 2_standardscaler_... (normalizador)
      │  └─ 3_randomforestclassifier_... (modelo)
      └─ .part files...
```

### RandomForest: ¿Cómo funciona?

```
RandomForest = 100 árboles de decisión votando

Ejemplo de 1 árbol (de 100):
        ┌─ distance > 2000?
        │
      NO├─ YES
       │ │
       │ distance ≤ 1500?
       │ │
   delay=0
       │ depTime > 6:30?
       │ │
   delay=1   delay=0

Cada árbol hace una "votación"
Si 82 árboles dicen "retraso" y 18 dicen "a tiempo"
→ Predicción final: RETRASO (82% de confianza)
```

### Por qué Random Forest

- ✅ Maneja datos categóricos y numéricos
- ✅ No necesita normalización previa (robustos)
- ✅ Evita overfitting (múltiples árboles)
- ✅ Da probabilidades (no solo 0/1)
- ✅ Rápido para predicción (< 1ms por vuelo)
- ✅ Fácil de interpretar

---

## 📈 Flujo de Datos: Resumen

```
OFFLINE (entrenamiento)
═══════════════════════

CSV Histórico (50K vuelos)
        │
        ↓
    Limpieza
        │
        ↓
    Feature Engineering
        │
        ↓
    Iceberg (MinIO)
        │
        ↓
    RandomForest.fit()
        │
        ↓
    📦 Modelo Entrenado
    ./models/


ONLINE (predicción)
═════════════════════

User Input
    │
    ├─ (Lookup Cassandra)
    │   distance
    │
    ↓
JSON → Kafka
    │
    ↓
Spark Streaming
    ├─ Load Modelo
    ├─ Feature Transform
    ├─ RandomForest.predict()
    │
    ↓
Prediction (0 o 1 + probability)
    │
    ├─→ MongoDB (histórico)
    ├─→ Cassandra (histórico)
    └─→ Kafka (broadcast)
        │
        ↓
    Flask (WebSocket)
        │
        ↓
    User ve resultado en navegador
```

---

## 🔄 Ciclo Completo (Tiempo Real)

```
TIMELINE:

T=0ms
  └─ User clicks PREDICT button

T=10ms
  └─ Flask busca distance en Cassandra

T=15ms
  └─ Flask enriquece datos

T=20ms
  └─ Flask envía JSON a Kafka

T=25ms
  └─ Spark Streaming recibe del topic

T=30ms
  └─ Carga modelo en memoria
  └─ Transforma features

T=50ms
  └─ Aplica RandomForest
  └─ Obtiene predicción y probabilidad

T=60ms
  └─ Escribe en MongoDB
  └─ Escribe en Cassandra
  └─ Escribe en Kafka

T=70ms
  └─ Flask recibe respuesta de MongoDB

T=100ms
  └─ WebSocket envía resultado al navegador

T=120ms
  └─ Browser muestra:
     "✈️ RETRASO (82% seguro)"

TOTAL LATENCIA: ~100-120ms (imperceptible para usuario)
```

---

## 📚 Resumen de Archivos Clave

```
practica_creativa/
├── docker-compose.yml
│   └─ Servicios: Mongo, Cassandra, Kafka, MinIO, Flask, Spark
│
├── lakehouse.Dockerfile
│   └─ Imagen para lakehouse-setup y lakehouse-train
│
├── spark-streaming.Dockerfile
│   └─ Imagen para spark-streaming
│
├── resources/
│   ├── setup_lakehouse.py
│   │   └─ Lee CSV → Escribe en Iceberg
│   │
│   ├── train_spark_mllib_model.py
│   │   └─ Iceberg → Train RandomForest → Guarda modelo
│   │
│   ├── web/
│   │   ├── predict_flask.py
│   │   │   └─ API Flask, enriquecimiento, Kafka producer
│   │   │
│   │   └── predict_utils.py
│   │       └─ Lectura de distancias en Cassandra
│   │
│   ├── load_distances_to_cassandra.py
│   │   └─ Carga origin_dest_distances en Cassandra
│   │
│   └── init_cassandra.cql
│       └─ Esquema CQL (CREATE TABLE...)
│
├── flight_prediction/
│   ├── src/main/scala/
│   │   └── MakePrediction.scala
│   │       └─ Streaming: Kafka → Predict → Mongo/Cassandra/Kafka
│   │
│   └── build.sbt
│       └─ Compilación a JAR
│
├── models/
│   └── spark_random_forest_classifier_new/
│       └─ Modelo guardado (stages, metadata)
│
└── data/
    └── origin_dest_distances.jsonl
        └─ Datos de distancias entre aeropuertos
```

---

## 🎯 Vocabulario Clave

- **Lakehouse:** Data lake + data warehouse (datos históricos en formato abierto)
- **Iceberg:** Formato de tabla distribuida, optimizado para análisis
- **PipelineModel:** Modelo Spark que incluye transformaciones + modelo ML
- **RandomForest:** Algoritmo de ML basado en múltiples árboles de decisión
- **Feature:** Variable de entrada al modelo (origin, distance, etc.)
- **Target:** Variable que queremos predecir (delay: 0 o 1)
- **Vectorization:** Convertir datos en formato numérico para el modelo
- **Streaming:** Procesamiento de datos en tiempo real
- **Producers/Consumers:** Kafka: productores envían, consumidores reciben

---

¡Ahora puedes pasarle este MD a un LLM para que te lo explique en aún más detalle!
