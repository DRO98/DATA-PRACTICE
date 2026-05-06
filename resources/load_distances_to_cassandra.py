#!/usr/bin/env python3
"""
load_distances_to_cassandra.py
===============================
Carga los datos de distancias origen-destino desde origin_dest_distances.jsonl
a la tabla Cassandra agile_data_science.origin_dest_distances

Uso (en Docker):
  python load_distances_to_cassandra.py --host cassandra --port 9042 \
    --file /app/project/data/origin_dest_distances.jsonl
"""

import json
import argparse
import sys
import time
from cassandra.cluster import Cluster
from cassandra.auth import PlainTextAuthProvider

def connect_cassandra(host='cassandra', port=9042, retries=10, delay=10):
    """Conecta a Cassandra con reintentos"""
    auth = PlainTextAuthProvider(username='cassandra', password='cassandra')
    
    for attempt in range(retries):
        try:
            print(f"🔌 Conectando a Cassandra en {host}:{port} (Intento {attempt+1}/{retries})...")
            cluster = Cluster([host], port=port, auth_provider=auth, protocol_version=5)
            session = cluster.connect()
            print("✅ ¡Conexión exitosa!")
            return cluster, session
        except Exception as e:
            print(f"   ❌ Error: {e}")
            if attempt < retries - 1:
                print(f"   ⏳ Esperando {delay}s antes de reintentar...")
                time.sleep(delay)
    
    raise Exception(f"No se pudo conectar a Cassandra después de {retries} intentos")

def load_distances(cassandra_session, jsonl_file):
    """Lee el archivo JSONL y carga los datos a Cassandra"""
    
    print(f"\n📖 Leyendo {jsonl_file}...")
    
    try:
        with open(jsonl_file, 'r') as f:
            lines = f.readlines()
    except FileNotFoundError:
        print(f"❌ Archivo no encontrado: {jsonl_file}")
        return False
    
    if not lines:
        print(f"⚠️  Archivo vacío: {jsonl_file}")
        return True
    
    # Preparar la sentencia INSERT
    insert_query = """
    INSERT INTO agile_data_science.origin_dest_distances (origin, dest, distance)
    VALUES (%s, %s, %s)
    """
    
    # Parsear y insertar
    count = 0
    errors = 0
    
    print(f"\n📝 Insertando {len(lines)} registros...")
    for i, line in enumerate(lines):
        try:
            data = json.loads(line.strip())
            origin = data.get('Origin')
            dest = data.get('Dest')
            distance = float(data.get('Distance', 0))
            
            cassandra_session.execute(insert_query, (origin, dest, distance))
            count += 1
            
            # Mostrar progreso cada 100 registros
            if (i + 1) % 100 == 0:
                print(f"   {i+1}/{len(lines)} insertados...")
        
        except json.JSONDecodeError as e:
            print(f"   ⚠️  Error JSON en línea {i+1}: {e}")
            errors += 1
        except Exception as e:
            print(f"   ⚠️  Error al insertar línea {i+1}: {e}")
            errors += 1
    
    print(f"\n✅ Carga completada:")
    print(f"   Insertados: {count}")
    print(f"   Errores: {errors}")
    
    # Verificar
    result = cassandra_session.execute(
        "SELECT COUNT(*) as cnt FROM agile_data_science.origin_dest_distances"
    )
    total = result.one().cnt
    print(f"   Total en tabla: {total}")
    
    return errors == 0

def main():
    parser = argparse.ArgumentParser(description="Carga distancias a Cassandra")
    parser.add_argument('--host', default='cassandra', help='Host de Cassandra')
    parser.add_argument('--port', type=int, default=9042, help='Puerto de Cassandra')
    parser.add_argument('--file', default='/app/data/origin_dest_distances.jsonl',
                       help='Ruta al archivo JSONL')
    parser.add_argument('--retries', type=int, default=10, help='Reintentos de conexión')
    
    args = parser.parse_args()
    
    print("=" * 60)
    print("  Cargador de Distancias → Cassandra")
    print("=" * 60)
    
    # Conectar a Cassandra
    try:
        cluster, session = connect_cassandra(args.host, args.port, args.retries)
    except Exception as e:
        print(f"\n❌ Fatal: {e}")
        sys.exit(1)
    
    # Cargar datos
    try:
        success = load_distances(session, args.file)
        if success:
            print("\n✅ Proceso completado exitosamente")
            sys.exit(0)
        else:
            print("\n⚠️  Proceso completado con errores")
            sys.exit(1)
    finally:
        session.shutdown()
        cluster.shutdown()

if __name__ == '__main__':
    main()
