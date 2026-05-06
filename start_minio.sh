#!/bin/bash
# ============================================================
# start_minio.sh — Lanza MinIO como Data Lakehouse local
# Compatible con S3 API → usado por Iceberg + Spark
# ============================================================

MINIO_DIR="$HOME/minio"
MINIO_DATA="$HOME/minio-data"
MINIO_BIN="$MINIO_DIR/minio"
MINIO_PORT=9000
MINIO_CONSOLE_PORT=9001

# Credenciales (deben coincidir con las de Spark/Iceberg)
export MINIO_ROOT_USER=minioadmin
export MINIO_ROOT_PASSWORD=minioadmin123

# ---- Instalación si no existe ----
if [ ! -f "$MINIO_BIN" ]; then
    echo "📦 Descargando MinIO..."
    mkdir -p "$MINIO_DIR"
    wget -q https://dl.min.io/server/minio/release/linux-amd64/minio -O "$MINIO_BIN"
    chmod +x "$MINIO_BIN"
    echo "✅ MinIO descargado en $MINIO_BIN"
fi

# ---- Instalar mc (MinIO Client) si no existe ----
MC_BIN="$MINIO_DIR/mc"
if [ ! -f "$MC_BIN" ]; then
    echo "📦 Descargando MinIO Client (mc)..."
    wget -q https://dl.min.io/client/mc/release/linux-amd64/mc -O "$MC_BIN"
    chmod +x "$MC_BIN"
    echo "✅ mc descargado"
fi

# ---- Crear directorio de datos ----
mkdir -p "$MINIO_DATA"

# ---- Lanzar MinIO en background ----
echo "🚀 Lanzando MinIO en puerto $MINIO_PORT (consola: $MINIO_CONSOLE_PORT)..."
nohup "$MINIO_BIN" server "$MINIO_DATA" \
    --address ":$MINIO_PORT" \
    --console-address ":$MINIO_CONSOLE_PORT" \
    > "$MINIO_DIR/minio.log" 2>&1 &

MINIO_PID=$!
echo "   PID: $MINIO_PID"
sleep 3

# Verificar que arrancó
if kill -0 $MINIO_PID 2>/dev/null; then
    echo "✅ MinIO corriendo"
    echo "   API:     http://localhost:$MINIO_PORT"
    echo "   Consola: http://localhost:$MINIO_CONSOLE_PORT"
    echo "   User:    $MINIO_ROOT_USER"
    echo "   Pass:    $MINIO_ROOT_PASSWORD"
else
    echo "❌ MinIO no arrancó. Ver log: $MINIO_DIR/minio.log"
    exit 1
fi

# ---- Crear bucket 'lakehouse' si no existe ----
echo ""
echo "🪣 Configurando bucket 'lakehouse'..."
"$MC_BIN" alias set local http://localhost:$MINIO_PORT $MINIO_ROOT_USER $MINIO_ROOT_PASSWORD --api S3v4 2>/dev/null

if "$MC_BIN" ls local/lakehouse > /dev/null 2>&1; then
    echo "   Bucket 'lakehouse' ya existe ✓"
else
    "$MC_BIN" mb local/lakehouse
    echo "   ✅ Bucket 'lakehouse' creado"
fi

echo ""
echo "======================================================"
echo " MinIO listo. Para detenerlo: kill $MINIO_PID"
echo " Log en: $MINIO_DIR/minio.log"
echo "======================================================"