-- =================================================================
-- POBLADO DEL MODELO DIMENSIONAL (ESTRELLA) 
-- =================================================================

-- 1. Poblar Dimensión Producto
INSERT INTO gold.dim_producto (nombre_producto, via_airflow_run_id)
SELECT DISTINCT name_contract_type, '{{ run_id }}'
FROM silver.cleaned_application
WHERE name_contract_type IS NOT NULL
ON CONFLICT (nombre_producto) DO NOTHING;


-- 2. Poblar Dimensión Cliente (Con variables predictivas y DISTINCT ON de seguridad)
INSERT INTO gold.dim_cliente (
    bk_id_solicitud, 
    code_gender, 
    name_education_type, 
    name_family_status, 
    cnt_children, 
    region_rating_client_w_city,
    days_birth, 
    ext_source_1, 
    ext_source_2, 
    ext_source_3,
    name_housing_type, 
    organization_type, 
    via_airflow_run_id
)
SELECT DISTINCT ON (bk_id_solicitud)
    bk_id_solicitud, 
    code_gender, 
    name_education_type, 
    name_family_status, 
    cnt_children,
    region_rating_client_w_city,
    days_birth,
    ext_source_1,
    ext_source_2,
    ext_source_3,
    name_housing_type,
    organization_type,
    '{{ run_id }}'
FROM silver.cleaned_application
ORDER BY bk_id_solicitud, fecha_ingestion DESC -- Nos quedamos con la última versión de la solicitud
ON CONFLICT (bk_id_solicitud) DO UPDATE SET
    code_gender = EXCLUDED.code_gender,
    name_education_type = EXCLUDED.name_education_type,
    name_family_status = EXCLUDED.name_family_status,
    cnt_children = EXCLUDED.cnt_children,
    region_rating_client_w_city = EXCLUDED.region_rating_client_w_city,
    days_birth = EXCLUDED.days_birth,
    ext_source_1 = EXCLUDED.ext_source_1,
    ext_source_2 = EXCLUDED.ext_source_2,
    ext_source_3 = EXCLUDED.ext_source_3,
    name_housing_type = EXCLUDED.name_housing_type,
    organization_type = EXCLUDED.organization_type,
    via_airflow_run_id = EXCLUDED.via_airflow_run_id,
    fecha_carga = CURRENT_TIMESTAMP;


-- 3. Poblar Dimensión Tiempo (Con casting explícito para evitar problemas de tipos)
INSERT INTO gold.dim_tiempo (fecha, anio, mes, trimestre, dia_semana)
SELECT DISTINCT 
    CURRENT_DATE, 
    CAST(EXTRACT(YEAR FROM CURRENT_DATE) AS INTEGER), 
    CAST(EXTRACT(MONTH FROM CURRENT_DATE) AS INTEGER), 
    CAST(EXTRACT(QUARTER FROM CURRENT_DATE) AS INTEGER), 
    CAST(EXTRACT(DOW FROM CURRENT_DATE) AS INTEGER)
ON CONFLICT (fecha) DO NOTHING;


-- 4. Poblar Tabla de Hechos (Fact Creditos)
-- Unimos Silver con las dimensiones y aplicamos LEFT JOIN estratégico para traer las predicciones
INSERT INTO gold.fact_creditos (
    dd_id_solicitud, 
    sk_cliente, 
    sk_producto, 
    sk_tiempo, 
    amt_credit, 
    amt_income_total, 
    amt_annuity, 
    days_employed, 
    amt_goods_price,
    credit_to_income_ratio, 
    annuity_income_ratio, 
    target, 
    score_riesgo, 
    decision_modelo, 
    via_airflow_run_id
)
SELECT DISTINCT ON (s.bk_id_solicitud)
    s.bk_id_solicitud AS dd_id_solicitud,
    c.sk_cliente,
    p.sk_producto,
    t.sk_tiempo,
    s.amt_credit,
    s.amt_income_total,
    s.amt_annuity,
    s.days_employed,
    s.amt_goods_price, -- Variable requerida en la vista de Inclusión Financiera
    s.credit_to_income_ratio,
    s.annuity_income_ratio,
    s.target,
    
    -- Inyección del resultado de Machine Learning
    ml.score_riesgo,
    ml.decision_modelo,
    
    '{{ run_id }}'
FROM silver.cleaned_application s
JOIN gold.dim_cliente c ON s.bk_id_solicitud = c.bk_id_solicitud
JOIN gold.dim_producto p ON s.name_contract_type = p.nombre_producto
CROSS JOIN (SELECT sk_tiempo FROM gold.dim_tiempo WHERE fecha = CURRENT_DATE LIMIT 1) t
-- El puente de datos con el nodo de ML:
LEFT JOIN silver.ml_predictions_staging ml ON s.bk_id_solicitud = ml.bk_id_solicitud
ORDER BY s.bk_id_solicitud, s.fecha_ingestion DESC

-- UPSERT seguro sin conflictos transaccionales
ON CONFLICT (dd_id_solicitud) DO UPDATE SET
    sk_tiempo = EXCLUDED.sk_tiempo,
    amt_credit = EXCLUDED.amt_credit,
    amt_income_total = EXCLUDED.amt_income_total,
    amt_annuity = EXCLUDED.amt_annuity,
    days_employed = EXCLUDED.days_employed,
    amt_goods_price = EXCLUDED.amt_goods_price,
    credit_to_income_ratio = EXCLUDED.credit_to_income_ratio,
    annuity_income_ratio = EXCLUDED.annuity_income_ratio,
    target = EXCLUDED.target,
    score_riesgo = EXCLUDED.score_riesgo,       -- Ahora se actualizará con el score de ML
    decision_modelo = EXCLUDED.decision_modelo, -- Ahora se actualizará con la decisión de ML
    via_airflow_run_id = EXCLUDED.via_airflow_run_id,
    fecha_carga = CURRENT_TIMESTAMP;