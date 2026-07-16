-- =================================================================
-- VISTAS SEMÁNTICAS PARA POWER BI (CAPA GOLD)
-- =================================================================

-- -----------------------------------------------------------------
-- PÁGINA 1: vw_gerencia_salud_cartera (El "Qué")
-- Objetivo: KPIs macro, tendencias temporales y funnel de aprobación.
-- -----------------------------------------------------------------
DROP VIEW IF EXISTS gold.vw_gerencia_salud_cartera CASCADE;
CREATE VIEW gold.vw_gerencia_salud_cartera AS
SELECT 
    t.anio AS "Año",
    t.mes AS "Mes",
    t.fecha AS "Fecha_Evaluacion",
    p.nombre_producto AS "Tipo_Producto",
    c.region_rating_client_w_city AS "Region_Cliente",
    
    -- Métricas Financieras
    f.amt_credit AS "Monto_Desembolsado_USD",
    
    -- Métricas del Modelo
    f.score_riesgo AS "Probabilidad_Mora_Proyectada",
    CASE 
        WHEN f.decision_modelo = 0 THEN 'Aprobado (Bajo Riesgo)'
        WHEN f.decision_modelo = 1 THEN 'Rechazado (Alto Riesgo)'
        ELSE 'Pendiente Evaluación'
    END AS "Estado_Aprobacion",
    
    -- Banderas para KPIs en Power BI
    CASE WHEN f.decision_modelo = 0 THEN 1 ELSE 0 END AS flag_aprobado,
    CASE WHEN f.decision_modelo = 1 THEN 1 ELSE 0 END AS flag_rechazado

FROM gold.fact_creditos f
JOIN gold.dim_tiempo t ON f.sk_tiempo = t.sk_tiempo
JOIN gold.dim_producto p ON f.sk_producto = p.sk_producto
JOIN gold.dim_cliente c ON f.sk_cliente = c.sk_cliente;


-- -----------------------------------------------------------------
-- PÁGINA 2: vw_gerencia_perfilamiento_riesgo (El "Por Qué")
-- Objetivo: Explicabilidad del modelo, dispersión de scores y ratios.
-- -----------------------------------------------------------------
DROP VIEW IF EXISTS gold.vw_gerencia_perfilamiento_riesgo CASCADE;
CREATE VIEW gold.vw_gerencia_perfilamiento_riesgo AS
SELECT 
    f.dd_id_solicitud AS "ID_Solicitud",
    
    -- Transformación amigable de variables temporales para gráficos de barras
    ABS(c.days_birth) / 365 AS "Edad_Años",
    ABS(f.days_employed) / 365 AS "Antiguedad_Laboral_Años",
    
    -- Top variables de LightGBM (Scores Externos)
    c.ext_source_1 AS "Score_Externo_1",
    c.ext_source_2 AS "Score_Externo_2",
    c.ext_source_3 AS "Score_Externo_3",
    
    -- Ratios Financieros
    f.credit_to_income_ratio AS "Ratio_Credito_Ingreso",
    f.annuity_income_ratio AS "Ratio_Cuota_Ingreso",
    
    -- Resultados del Modelo
    f.score_riesgo AS "Nivel_Riesgo_Modelo",
    CASE WHEN f.decision_modelo = 1 THEN 'Alto Riesgo' ELSE 'Bajo Riesgo' END AS "Categoria_Riesgo"

FROM gold.fact_creditos f
JOIN gold.dim_cliente c ON f.sk_cliente = c.sk_cliente;


-- -----------------------------------------------------------------
-- PÁGINA 3: vw_gerencia_inclusion_financiera (La Misión)
-- Objetivo: Medir el impacto en la población "Invisible" (No Bancarizados).
-- -----------------------------------------------------------------
DROP VIEW IF EXISTS gold.vw_gerencia_inclusion_financiera CASCADE;
CREATE VIEW gold.vw_gerencia_inclusion_financiera AS
SELECT 
    f.dd_id_solicitud AS "ID_Solicitud",
    
    -- Lógica Core de Negocio: Identificar a los "Invisibles"
    CASE 
        WHEN c.ext_source_1 IS NULL AND c.ext_source_2 IS NULL AND c.ext_source_3 IS NULL 
            THEN 'Invisibles (Sin Historial)'
        WHEN c.ext_source_1 IS NULL OR c.ext_source_2 IS NULL OR c.ext_source_3 IS NULL 
            THEN 'Historial Incompleto'
        ELSE 'Bancarizados (Historial Completo)'
    END AS "Perfil_Bancarizacion",
    
    -- Variables que "salvan" al cliente
    c.name_family_status AS "Estado_Civil",
    c.name_housing_type AS "Tipo_Vivienda",
    c.organization_type AS "Sector_Laboral",
    f.amt_goods_price AS "Valor_Bienes_Declarados",
    
    -- Métricas de Impacto
    f.amt_credit AS "Oportunidad_Mercado_USD",
    CASE WHEN f.decision_modelo = 0 THEN 1 ELSE 0 END AS "Fue_Aprobado"

FROM gold.fact_creditos f
JOIN gold.dim_cliente c ON f.sk_cliente = c.sk_cliente
-- Solo nos interesa analizar los clientes que el modelo Aprobó o Rechazó (ignorando nulos si los hay)
WHERE f.decision_modelo IS NOT NULL;