from airflow import DAG
import os
from airflow.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.common.sql.operators.sql import SQLCheckOperator
from datetime import datetime, timedelta

# Importamos nuestra lógica de negocio aislando responsabilidades
from src.etl.extract.drive_ingestion import download_dataset_dinamico
from src.etl.load.bronze_loader import crear_tabla_bronze_si_no_existe
from src.etl.load.bronze_loader import cargar_bronze_por_lotes
from src.etl.transform.inferencia_ml_batch import ejecutar_inferencia_diaria


# Diccionario de argumentos por defecto para las tareas
default_args = {
    'owner': 'tesistas',
    'depends_on_past': False,
    'start_date': datetime(2026, 5, 24),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Definición del DAG (Flujo de trabajo)
with DAG(
    dag_id='pipeline_kaggledataset',
    default_args=default_args,
    description='Pipeline ELT híbrido',
    schedule_interval=None, # None significa que se ejecuta manualmente (On-demand)
    catchup=False,
    tags=['bronze', 'silver', 'gold', 'riesgo_crediticio'],
) as dag:

    #TAREAS del DAG
    
    #Tarea 1 (Paralelo): Descargar y/o verificar csv del dataset Kaggle (train y test)
    #======================================================================
    # Tarea a: Verificar y Descargar application_train.csv
    descargar_drive_train = PythonOperator(
        task_id='descargar_application_train',
        python_callable=download_dataset_dinamico,
        templates_dict={
            'file_name': 'application_train.csv',
            'drive_id': os.getenv("DRIVE_TRAIN_ID") 
        }
    )


    # Tarea b: Verificar y Descargar application_test.csv
    descargar_drive_test = PythonOperator(
        task_id='descargar_application_test',
        python_callable=download_dataset_dinamico,
        templates_dict={
            'file_name': 'application_test.csv',
            'drive_id': os.getenv("DRIVE_TEST_ID") 
        }
    )
    #======================================================================
    
    # Tarea 2: Crear Bronze si no existe
    tarea_crear_tabla_bronze = PythonOperator(
        task_id='crear_tabla_bronze_si_no_existe',
        python_callable=crear_tabla_bronze_si_no_existe,
        op_kwargs={'nombre_archivo': 'application_train.csv'},
        provide_context=True
    )
    
    # Tarea 3: Cargar datos a schema bronze
    tarea_cargar_postgres_bronze = PythonOperator(
        task_id='carga_masiva_a_postgres_bronze',
        python_callable=cargar_bronze_por_lotes,
    )
    
    tarea_transformar_silver = SQLExecuteQueryOperator(
        task_id='transformacion_elt_a_silver',
        conn_id='POSTGRES_ETL',
        sql='sql/silver/transform_bronze_to_silver.sql',
        autocommit=True
    )
    
    # Tarea 5: Evaluar créditos
    tarea_inferencia_ml = PythonOperator(
        task_id='evaluacion_crediticia_ML',
        python_callable=ejecutar_inferencia_diaria,
        provide_context=True
    )
    
    tarea_verificar_calidad_silver = SQLCheckOperator(
        task_id='dq_check_silver_to_gold',
        conn_id='POSTGRES_ETL',
        # La consulta debe devolver una sola fila con valores booleanos (True)
        sql='sql/silver/data_quality_checks.sql',
    )
    
    tarea_transformar_gold = SQLExecuteQueryOperator(
        task_id='transformacion_elt_a_gold',
        conn_id='POSTGRES_ETL',
        sql='sql/gold/transform_silver_to_gold.sql',
        autocommit=True
    )

    # LINAJE COMPLETO CORREGIDO
    [descargar_drive_train, descargar_drive_test] >> tarea_crear_tabla_bronze >> tarea_cargar_postgres_bronze >> \
    tarea_transformar_silver >> tarea_inferencia_ml >> tarea_verificar_calidad_silver >> tarea_transformar_gold
