import pandas as pd
import joblib
from airflow.providers.postgres.hooks.postgres import PostgresHook
import re

def ejecutar_inferencia_diaria(**kwargs):
    """
    Extrae los nuevos registros de Silver, ejecuta el modelo LightGBM 
    y guarda las predicciones para el paso a Gold.
    """
    print("Iniciando nodo de inferencia ML...")
    
# 1. Conexión a la base de datos usando el Hook nativo de Airflow
    hook = PostgresHook(postgres_conn_id='POSTGRES_ETL')
    engine = hook.get_sqlalchemy_engine()
    
    # Obtenemos el ID de la ejecución actual de Airflow para procesar solo lo nuevo
    run_id = kwargs['dag_run'].run_id
    
    # 2. Extracción exclusiva de las solicitudes nuevas
    query = f"""
        SELECT * FROM silver.cleaned_application 
        WHERE via_airflow_run_id = '{run_id}';
    """
    df_nuevos = pd.read_sql(query, engine)
    
    if df_nuevos.empty:
        print("No hay nuevas solicitudes para evaluar hoy.")
        return
        
    print(f"Evaluando {len(df_nuevos)} solicitudes nuevas...")

    # 3. Preparación estricta de las columnas (Igual que en el entrenamiento)
    # Guardamos los IDs reales para saber a quién pertenece cada predicción
    ids_solicitud = df_nuevos['bk_id_solicitud']
    
    # Eliminamos variables de auditoría y Target (que obviamente viene vacío o nulo en producción)
    columnas_auditoria = ['bk_id_solicitud', 'target', 'via_airflow_run_id', 'fecha_ingestion']
    X_nuevos = df_nuevos.drop(columns=[col for col in columnas_auditoria if col in df_nuevos.columns], errors='ignore')
    
    # Limpiamos nombres y categorizamos
    X_nuevos.columns = [re.sub(r'[{}":,\[\] ]', '_', col) for col in X_nuevos.columns]
    for col in X_nuevos.select_dtypes(include=['object']).columns:
        X_nuevos[col] = X_nuevos[col].astype('category')

    # 4. Cargar el "Cerebro" exportado
    modelo = joblib.load('/opt/airflow/model_trained/lgbm_credit_risk_model.pkl') 
    
    # 5. Generar las predicciones
    score_riesgo = modelo.predict_proba(X_nuevos)[:, 1] # Probabilidad de 0 a 1
    decision_modelo = modelo.predict(X_nuevos)          # 0 (Aprobado) o 1 (Rechazo/Revisión)
    
    # 6. Guardar predicciones en una tabla Staging (Puente temporal)
    df_predicciones = pd.DataFrame({
        'bk_id_solicitud': ids_solicitud,
        'score_riesgo': score_riesgo,
        'decision_modelo': decision_modelo,
        'via_airflow_run_id': run_id
    })
    
    # Insertamos en la tabla staging para que el DQ Check la evalúe
    df_predicciones.to_sql('ml_predictions_staging', engine, schema='silver', if_exists='append', index=False)
    
    print("Inferencia completada exitosamente.")