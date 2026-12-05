-- One row per (encounter, surgical kit); the latest staging row wins.
WITH c AS (
    SELECT DISTINCT ON (s.encounter_id, s.surgical_kit_id) s.*
    FROM staging.stg_healthcare_records s
    WHERE s.staging_id > :from_id AND s.staging_id <= :to_id
      AND s.dq_status <> 'rejected'
      AND s.surgical_kit_id IS NOT NULL
    ORDER BY s.encounter_id, s.surgical_kit_id, s.staging_id DESC
)
INSERT INTO warehouse.fact_inventory (
    encounter_id, surgical_kit_key, expiration_date_key, kit_unit_cost_usd,
    kit_current_stock, kit_reorder_point, kit_lead_time_days,
    stockout_risk_flag, weekly_procedure_volume, projected_demand_4wk,
    days_of_supply
)
SELECT
    c.encounter_id, k.surgical_kit_key,
    to_char(c.kit_expiration_date, 'YYYYMMDD')::int,
    c.kit_unit_cost_usd, c.kit_current_stock, c.kit_reorder_point,
    c.kit_lead_time_days, c.stockout_risk_flag, c.weekly_procedure_volume,
    c.projected_demand_4wk, c.days_of_supply
FROM c
JOIN warehouse.fact_encounters e  ON e.encounter_id    = c.encounter_id
JOIN warehouse.dim_surgical_kit k ON k.surgical_kit_id = c.surgical_kit_id
ON CONFLICT (encounter_id, surgical_kit_key) DO UPDATE SET
    expiration_date_key     = EXCLUDED.expiration_date_key,
    kit_unit_cost_usd       = EXCLUDED.kit_unit_cost_usd,
    kit_current_stock       = EXCLUDED.kit_current_stock,
    kit_reorder_point       = EXCLUDED.kit_reorder_point,
    kit_lead_time_days      = EXCLUDED.kit_lead_time_days,
    stockout_risk_flag      = EXCLUDED.stockout_risk_flag,
    weekly_procedure_volume = EXCLUDED.weekly_procedure_volume,
    projected_demand_4wk    = EXCLUDED.projected_demand_4wk,
    days_of_supply          = EXCLUDED.days_of_supply;
