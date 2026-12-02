-- One row per (encounter, equipment type); the latest staging row wins.
WITH c AS (
    SELECT DISTINCT ON (s.encounter_id, s.equipment_type) s.*
    FROM staging.stg_healthcare_records s
    WHERE s.staging_id > :from_id AND s.staging_id <= :to_id
      AND s.dq_status <> 'rejected'
      AND s.equipment_type IS NOT NULL
    ORDER BY s.encounter_id, s.equipment_type, s.staging_id DESC
)
INSERT INTO warehouse.fact_equipment_usage (
    encounter_id, equipment_key, equipment_usage_minutes, consumable_supply_cost_usd
)
SELECT
    c.encounter_id, q.equipment_key, c.equipment_usage_minutes, c.consumable_supply_cost_usd
FROM c
JOIN warehouse.fact_encounters e ON e.encounter_id   = c.encounter_id
JOIN warehouse.dim_equipment q   ON q.equipment_type = c.equipment_type
ON CONFLICT (encounter_id, equipment_key) DO UPDATE SET
    equipment_usage_minutes    = EXCLUDED.equipment_usage_minutes,
    consumable_supply_cost_usd = EXCLUDED.consumable_supply_cost_usd;
