            SELECT 
                -- 1. Regla de Outliers: No debe existir el valor 365243 en días de empleo
                (SELECT COUNT(*) FROM silver.cleaned_application WHERE days_employed = 365243) = 0 AS check_outliers_empleo,
                
                -- 2. Regla de Integridad: La llave de negocio nunca debe ser nula
                (SELECT COUNT(*) FROM silver.cleaned_application WHERE bk_id_solicitud IS NULL) = 0 AS check_pk_nula,
                
                -- 3. Regla de Dominio: El ratio de crédito debe ser matemáticamente válido (no negativo)
                (SELECT COUNT(*) FROM silver.cleaned_application WHERE credit_to_income_ratio < 0) = 0 AS check_ratio_valido,

                -- 4. Regla de Predicciones: Probabilidad entre 0 y 1, y decisión generada
                (SELECT COUNT(*) FROM silver.ml_predictions_staging 
                WHERE (score_riesgo < 0 OR score_riesgo > 1 OR decision_modelo IS NULL) 
                AND via_airflow_run_id = '{{ run_id }}') = 0 AS check_predicciones_ml;