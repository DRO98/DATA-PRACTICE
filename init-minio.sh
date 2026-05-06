#!/bin/bash
# init-minio.sh — Inicializa MinIO con bucket 'lakehouse' y estructura de directorios
# Uso: bash init-minio.sh [ENDPOINT] [ACCESS_KEY] [SECRET_KEY]

ENDPOINT=${1:-http://localhost:9000}
ACCESS_KEY=${2:-minioadmin}
SECRET_KEY=${3:-minioadmin123}

echo "🚀 Inicializando MinIO en $ENDPOINT"
echo "   Acceso: $ACCESS_KEY"

# Instalar minio client si no existe
if ! command -v mc &> /dev/null; then
    echo "📥 Instalando minio-client..."
    curl -o /tmp/mc https://dl.min.io/client/mc/release/linux-amd64/mc
    chmod +x /tmp/mc
    MC="/tmp/mc"
else
    MC="mc"
fi

# Agregar alias para MinIO
echo "🔗 Configurando alias 'lakehouse' en minio-client..."
$MC alias set lakehouse $ENDPOINT $ACCESS_KEY $SECRET_KEY

# Crear bucket
echo "📦 Creando bucket 'lakehouse'..."
$MC mb lakehouse/lakehouse --ignore-existing

# Crear estructura de directorios
echo "📁 Creando directorios..."
$MC put /dev/null lakehouse/lakehouse/flights/.keep
$MC put /dev/null lakehouse/lakehouse/models/.keep

# Listar contenido
echo "✅ Contenido de MinIO:"
$MC ls -r lakehouse/lakehouse/

echo ""
echo "✅ MinIO inicializado exitosamente"
echo "   Bucket: s3a://lakehouse/"
echo "   Ruta datos: s3a://lakehouse/flights/"
echo "   Ruta modelos: s3a://lakehouse/models/"
