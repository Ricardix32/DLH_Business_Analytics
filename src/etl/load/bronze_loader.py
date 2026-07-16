import os
import glob
import shutil
import pandas as pd
import logging
import io
import psycopg2
from sqlalchemy import text, inspect
from airflow.providers.postgres.hooks.postgres import PostgresHook

# =================================================================
# CONFIGURACIONES GLOBALES (DRY Principle)
# =================================================================
RAW_DIR = '/opt/airflow/data/raw/'
ARCHIVE_DIR = '/opt/airflow/data/archive/'

# =================================================================
# FUNCIONES AUXILIARES
# =================================================================

def mover_archivo_a_historico(ruta_archivo, carpeta_destino):
    """
    Mueve un archivo procesado a la zona de Cold Storage (Archive).
    Evita conflictos de metadatos en volúmenes Docker/WSL2.
    """
    try:
        os.makedirs(carpeta_destino, exist_ok=True)
        destino_final = os.path.join(carpeta_destino, os.path.basename(ruta_archivo))
        
        # Enfoque defensivo: copyfile + remove
        shutil.copyfile(ruta_archivo, destino_final)
        os.remove(ruta_archivo)
        
        logging.info(f"📁 Archivo encapsulado y movido a: {destino_final}")
        return True
    except Exception as e:
        logging.error(f"❌ Error al mover el archivo {ruta_archivo}: {e}")
        return False
    
# =================================================================
# TAREAS PRINCIPALES
# =================================================================

def crear_tabla_bronze_si_no_existe(nombre_archivo='application_train.csv'):
    hook = PostgresHook(postgres_conn_id='POSTGRES_ETL')
    engine = hook.get_sqlalchemy_engine()
    inspector = inspect(engine)
    
    if not inspector.has_table('raw_application', schema='bronze'):
        logging.info("Creando tabla bronze.raw_application...")
        
        # LÓGICA DE BÚSQUEDA INTELIGENTE
        ruta_raw = os.path.join(RAW_DIR, nombre_archivo)
        ruta_archive = os.path.join(ARCHIVE_DIR, nombre_archivo)
        
        # Verificamos dónde está el archivo para usar esa ruta
        if os.path.exists(ruta_raw):
            csv_path = ruta_raw
            logging.info(f"Archivo encontrado en zona caliente: {csv_path}")
        elif os.path.exists(ruta_archive):
            csv_path = ruta_archive
            logging.info(f"Archivo encontrado en zona histórica: {csv_path}")
        else:
            raise FileNotFoundError(f"❌ El archivo {nombre_archivo} no existe ni en RAW ni en ARCHIVE. Descárgalo primero.")

        # Leemos la muestra usando la ruta encontrada
        df_sample = pd.read_csv(csv_path, nrows=1000, dtype={'SK_ID_CURR': str})
        columns = ['id_secuencial SERIAL PRIMARY KEY']
        
        # ... (El resto de tu código de inferencia de columnas se mantiene exactamente igual) ...
        for col in df_sample.columns:
            dtype = df_sample[col].dtype
            if pd.api.types.is_integer_dtype(dtype):
                sql_type = "INTEGER"
            elif pd.api.types.is_float_dtype(dtype):
                sql_type = "NUMERIC(15,2)"
            else:
                sql_type = "VARCHAR(255)"
            col_normalized = col.lower()
            columns.append(f'"{col_normalized}" {sql_type}')
            
        # Auditoría
        columns.append('"via_airflow_run_id" VARCHAR(100)')
        columns.append('"nombre_archivo_fuente" VARCHAR(100)')
        columns.append('"fecha_ingestion" TIMESTAMP DEFAULT CURRENT_TIMESTAMP')
        
        create_sql = f"CREATE TABLE bronze.raw_application ({', '.join(columns)});"
        with engine.begin() as conn:
            conn.execute(text(create_sql))
            conn.execute(text('''
                CREATE INDEX IF NOT EXISTS idx_bronze_raw_application_sk_id
                ON bronze.raw_application(sk_id_curr);
            '''))
        logging.info("Tabla e índice creados exitosamente.")
    else:
        logging.info("La tabla bronze.raw_application ya existe. Se omite la creación.")


def cargar_bronze_por_lotes(**kwargs):
    """
    Escanea la carpeta RAW, carga todos los CSV a Bronze usando COPY,
    y los mueve a ARCHIVE si la carga fue exitosa.
    """
    run_id = kwargs.get('run_id', 'id_no_encontrado')
    logging.info(f"Iniciando carga a Bronze con COPY. Run ID: {run_id}")

    hook = PostgresHook(postgres_conn_id='POSTGRES_ETL')
    engine = hook.get_sqlalchemy_engine()

    # 2. BUSCAR TODOS LOS ARCHIVOS EN RAW
    archivos_raw = glob.glob(os.path.join(RAW_DIR, '*.csv'))
    
    if not archivos_raw:
        logging.info("No hay archivos en RAW para procesar.")
        return

    chunk_size = 50000 
    conn_psycopg2 = hook.get_conn()
    cursor = conn_psycopg2.cursor()

    try:
        # 3. ITERAR SOBRE CADA ARCHIVO (Train, Test, etc.)
        for file_path in archivos_raw:
            nombre_archivo = os.path.basename(file_path)
            logging.info(f"Procesando: {nombre_archivo}")

            iterador = pd.read_csv(
                file_path,
                chunksize=chunk_size,
                dtype={'SK_ID_CURR': str},
                keep_default_na=True,
                na_values=['', 'NA', 'null']
            )

            for i, chunk in enumerate(iterador):
                # Auditoría dinámica
                chunk['via_airflow_run_id'] = run_id
                chunk['nombre_archivo_fuente'] = nombre_archivo  # Ahora registrará si fue train o test
                chunk['fecha_ingestion'] = pd.Timestamp.now()
                
                chunk.columns = chunk.columns.str.lower()

                buffer = io.StringIO()
                chunk.to_csv(buffer, index=False, header=True, sep='\t')
                buffer.seek(0)

                # COPY dinámico (Nos salva del problema de TARGET)
                copy_sql = """
                    COPY bronze.raw_application ({})
                    FROM STDIN WITH (FORMAT CSV, DELIMITER '\t', HEADER TRUE);
                """.format(', '.join(f'"{col}"' for col in chunk.columns))
                
                cursor.copy_expert(copy_sql, buffer)
            
            # Commit por cada archivo terminado
            conn_psycopg2.commit()
            logging.info(f"✅ {nombre_archivo} insertado por completo.")

            # 4. MOVER A ARCHIVE TRAS ÉXITO
            mover_archivo_a_historico(file_path, ARCHIVE_DIR)

        logging.info("Toda la carpeta RAW fue procesada y archivada correctamente.")

    except Exception as e:
        conn_psycopg2.rollback()
        logging.error(f"Error en el proceso de carga: {e}")
        raise
    finally:
        cursor.close()
        conn_psycopg2.close()