-- =============================================
-- Data Warehouse: credit_risk_warehouse
-- Arquitectura Medallion y Kimball
-- =============================================

CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

-- =============================================
-- BRONZE: Registro Histórico Inmutable (Append-only)
-- =============================================

-- Uso de desarrollo únicamente
DROP TABLE IF EXISTS bronze.raw_application CASCADE; 
--Aquí estaba Bronze

--índice sobre la clave de negocio para acelerar las futuras consultas hacia la capa Silver

-- =============================================
-- SILVER: Datos limpios 
-- =============================================

DROP TABLE IF EXISTS silver.cleaned_application CASCADE;

-- =============================================
-- SILVER: Datos limpios y tipados (Data Contract)
-- =============================================

DROP TABLE IF EXISTS silver.cleaned_application CASCADE;

CREATE TABLE silver.cleaned_application (
    -- =========================================================
    -- IDENTIFICADOR Y TARGET
    -- =========================================================
    bk_id_solicitud INTEGER PRIMARY KEY,   -- SK_ID_CURR
    target SMALLINT,                       -- 0 = buen pagador, 1 = moroso

    -- =========================================================
    -- VARIABLES DE CONTRATO Y DEMOGRÁFICAS BÁSICAS
    -- =========================================================
    name_contract_type VARCHAR(50),
    code_gender VARCHAR(10),
    flag_own_car VARCHAR(1),
    flag_own_realty VARCHAR(1),
    cnt_children SMALLINT,

    -- =========================================================
    -- MONTOS FINANCIEROS
    -- =========================================================
    amt_income_total NUMERIC(12,2),
    amt_credit NUMERIC(12,2),
    amt_annuity NUMERIC(12,2),
    amt_goods_price NUMERIC(12,2),

    -- =========================================================
    -- CATEGORÍAS DESCRIPTIVAS (SUITE, INGRESOS, EDUCACIÓN, etc.)
    -- =========================================================
    name_type_suite VARCHAR(50),
    name_income_type VARCHAR(50),
    name_education_type VARCHAR(50),
    name_family_status VARCHAR(50),
    name_housing_type VARCHAR(50),

    -- =========================================================
    -- DATOS GEOGRÁFICOS Y DE TIEMPO
    -- =========================================================
    region_population_relative NUMERIC(8,6),
    days_birth INTEGER,                     -- negativo (días antes de la solicitud)
    days_employed INTEGER,                  -- puede tener 365243 como centinela
    days_registration INTEGER,
    days_id_publish INTEGER,
    own_car_age SMALLINT,

    -- =========================================================
    -- BANDERAS DE CONTACTO (FLAGS)
    -- =========================================================
    flag_mobil SMALLINT,
    flag_emp_phone SMALLINT,
    flag_work_phone SMALLINT,
    flag_cont_mobile SMALLINT,
    flag_phone SMALLINT,
    flag_email SMALLINT,

    -- =========================================================
    -- OCUPACIÓN, FAMILIA, REGIÓN Y HORARIO
    -- =========================================================
    occupation_type VARCHAR(50),
    cnt_fam_members SMALLINT,
    region_rating_client SMALLINT,
    region_rating_client_w_city SMALLINT,
    weekday_appr_process_start VARCHAR(15),
    hour_appr_process_start SMALLINT,

    -- =========================================================
    -- VALIDACIONES DE DIRECCIÓN (banderas)
    -- =========================================================
    reg_region_not_live_region SMALLINT,
    reg_region_not_work_region SMALLINT,
    live_region_not_work_region SMALLINT,
    reg_city_not_live_city SMALLINT,
    reg_city_not_work_city SMALLINT,
    live_city_not_work_city SMALLINT,

    organization_type VARCHAR(50),

    -- =========================================================
    -- SCORES EXTERNOS (BURÓ DE CRÉDITO)
    -- =========================================================
    ext_source_1 NUMERIC(8,6),
    ext_source_2 NUMERIC(8,6),
    ext_source_3 NUMERIC(8,6),

    -- =========================================================
    -- VARIABLES DE VIVIENDA (AVG, MODE, MEDI) – 39 columnas
    -- =========================================================
    apartments_avg NUMERIC(12,2),
    basementarea_avg NUMERIC(12,2),
    years_beginexpluatation_avg NUMERIC(12,2),
    years_build_avg NUMERIC(12,2),
    commonarea_avg NUMERIC(12,2),
    elevators_avg NUMERIC(12,2),
    entrances_avg NUMERIC(12,2),
    floorsmax_avg NUMERIC(12,2),
    floorsmin_avg NUMERIC(12,2),
    landarea_avg NUMERIC(12,2),
    livingapartments_avg NUMERIC(12,2),
    livingarea_avg NUMERIC(12,2),
    nonlivingapartments_avg NUMERIC(12,2),
    nonlivingarea_avg NUMERIC(12,2),
    apartments_mode NUMERIC(12,2),
    basementarea_mode NUMERIC(12,2),
    years_beginexpluatation_mode NUMERIC(12,2),
    years_build_mode NUMERIC(12,2),
    commonarea_mode NUMERIC(12,2),
    elevators_mode NUMERIC(12,2),
    entrances_mode NUMERIC(12,2),
    floorsmax_mode NUMERIC(12,2),
    floorsmin_mode NUMERIC(12,2),
    landarea_mode NUMERIC(12,2),
    livingapartments_mode NUMERIC(12,2),
    livingarea_mode NUMERIC(12,2),
    nonlivingapartments_mode NUMERIC(12,2),
    nonlivingarea_mode NUMERIC(12,2),
    apartments_medi NUMERIC(12,2),
    basementarea_medi NUMERIC(12,2),
    years_beginexpluatation_medi NUMERIC(12,2),
    years_build_medi NUMERIC(12,2),
    commonarea_medi NUMERIC(12,2),
    elevators_medi NUMERIC(12,2),
    entrances_medi NUMERIC(12,2),
    floorsmax_medi NUMERIC(12,2),
    floorsmin_medi NUMERIC(12,2),
    landarea_medi NUMERIC(12,2),
    livingapartments_medi NUMERIC(12,2),
    livingarea_medi NUMERIC(12,2),
    nonlivingapartments_medi NUMERIC(12,2),
    nonlivingarea_medi NUMERIC(12,2),

    -- =========================================================
    -- VARIABLES DE VIVIENDA (MODO y ESTADO)
    -- =========================================================
    fondkapremont_mode VARCHAR(50),
    housetype_mode VARCHAR(50),
    wallsmaterial_mode VARCHAR(50),
    emergencystate_mode VARCHAR(50),

    -- =========================================================
    -- INDICADORES DE CIRCULO SOCIAL (morosidad en el entorno)
    -- =========================================================
    obs_30_cnt_social_circle NUMERIC(12,2),
    def_30_cnt_social_circle NUMERIC(12,2),
    obs_60_cnt_social_circle NUMERIC(12,2),
    def_60_cnt_social_circle NUMERIC(12,2),

    -- =========================================================
    -- DÍAS DESDE ÚLTIMO CAMBIO DE TELÉFONO
    -- =========================================================
    days_last_phone_change INTEGER,

    -- =========================================================
    -- FLAGS DE DOCUMENTOS PRESENTADOS (FLAG_DOCUMENT_2 al 21)
    -- =========================================================
    flag_document_2 SMALLINT,
    flag_document_3 SMALLINT,
    flag_document_4 SMALLINT,
    flag_document_5 SMALLINT,
    flag_document_6 SMALLINT,
    flag_document_7 SMALLINT,
    flag_document_8 SMALLINT,
    flag_document_9 SMALLINT,
    flag_document_10 SMALLINT,
    flag_document_11 SMALLINT,
    flag_document_12 SMALLINT,
    flag_document_13 SMALLINT,
    flag_document_14 SMALLINT,
    flag_document_15 SMALLINT,
    flag_document_16 SMALLINT,
    flag_document_17 SMALLINT,
    flag_document_18 SMALLINT,
    flag_document_19 SMALLINT,
    flag_document_20 SMALLINT,
    flag_document_21 SMALLINT,

    -- =========================================================
    -- CONSULTAS A BURÓ DE CRÉDITO POR PLAZO
    -- =========================================================
    amt_req_credit_bureau_hour NUMERIC(12,2),
    amt_req_credit_bureau_day NUMERIC(12,2),
    amt_req_credit_bureau_week NUMERIC(12,2),
    amt_req_credit_bureau_mon NUMERIC(12,2),
    amt_req_credit_bureau_qrt NUMERIC(12,2),
    amt_req_credit_bureau_year NUMERIC(12,2),

    -- =========================================================
    -- ENRIQUECIMIENTO (INGENIERÍA DE CARACTERÍSTICAS) – Creados en Silver
    -- =========================================================
    credit_to_income_ratio NUMERIC(10,4),
    annuity_income_ratio NUMERIC(10,4),

    -- =========================================================
    -- GOBERNANZA Y AUDITORÍA (Metadatos de la carga)
    -- =========================================================
    via_airflow_run_id VARCHAR(100),
    fecha_ingestion TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- =================================================================
-- CAPA GOLD: Modelado Dimensional (Star Schema - Kimball)
-- =================================================================

-- 1. Dimensión Tiempo
DROP TABLE IF EXISTS gold.dim_tiempo CASCADE;
CREATE TABLE gold.dim_tiempo (
    sk_tiempo SERIAL PRIMARY KEY,
    fecha DATE UNIQUE,
    anio INTEGER,
    mes INTEGER,
    trimestre INTEGER,
    dia_semana INTEGER
);

-- 2. Dimensión Producto (Antes Contrato)
DROP TABLE IF EXISTS gold.dim_producto CASCADE;
CREATE TABLE gold.dim_producto (
    sk_producto SERIAL PRIMARY KEY,
    nombre_producto VARCHAR(50) UNIQUE, -- Ej. Cash loans, Revolving loans
    via_airflow_run_id VARCHAR(100),
    fecha_carga TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 3. Dimensión Cliente (Enriquecida)
DROP TABLE IF EXISTS gold.dim_cliente CASCADE;
CREATE TABLE gold.dim_cliente (
    sk_cliente SERIAL PRIMARY KEY,
    bk_id_solicitud INTEGER UNIQUE,
    code_gender VARCHAR(10),
    name_education_type VARCHAR(50),
    name_family_status VARCHAR(50),
    cnt_children SMALLINT,
    
    -- NUEVAS COLUMNAS PARA LAS VISTAS
    region_rating_client_w_city SMALLINT,
    days_birth INTEGER,
    ext_source_1 NUMERIC(10,6),
    ext_source_2 NUMERIC(10,6),
    ext_source_3 NUMERIC(10,6),
    name_housing_type VARCHAR(50),
    organization_type VARCHAR(100),
    
    via_airflow_run_id VARCHAR(100),
    fecha_carga TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- 4. Tabla de Hechos (Fact Creditos - Enriquecida)
DROP TABLE IF EXISTS gold.fact_creditos CASCADE;
CREATE TABLE gold.fact_creditos (
    sk_fact SERIAL PRIMARY KEY,
    dd_id_solicitud INTEGER UNIQUE, 
    sk_cliente INTEGER REFERENCES gold.dim_cliente(sk_cliente),
    sk_producto INTEGER REFERENCES gold.dim_producto(sk_producto),
    sk_tiempo INTEGER REFERENCES gold.dim_tiempo(sk_tiempo),
    
    -- Métricas (Medidas)
    amt_credit NUMERIC(12,2),
    amt_income_total NUMERIC(12,2),
    amt_annuity NUMERIC(12,2),
    days_employed INTEGER,
    
    -- NUEVA COLUMNA PARA LA VISTA DE INCLUSIÓN
    amt_goods_price NUMERIC(12,2),
    
    -- Ratios
    credit_to_income_ratio NUMERIC(10,4),
    annuity_income_ratio NUMERIC(10,4),
    
    target SMALLINT,
    score_riesgo NUMERIC(5,4), 
    decision_modelo SMALLINT, 
    
    via_airflow_run_id VARCHAR(100),
    fecha_carga TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- =================================================================
-- CREACIÓN DE ÍNDICES PARA OPTIMIZACIÓN DE LECTURA (Power BI)
-- =================================================================
CREATE INDEX idx_fact_cliente ON gold.fact_creditos(sk_cliente);
CREATE INDEX idx_fact_producto ON gold.fact_creditos(sk_producto);
CREATE INDEX idx_fact_tiempo ON gold.fact_creditos(sk_tiempo);
CREATE INDEX idx_composite_transaction ON gold.fact_creditos (sk_cliente, sk_producto, sk_tiempo);