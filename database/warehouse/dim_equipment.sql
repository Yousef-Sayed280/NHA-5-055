INSERT INTO warehouse.dim_equipment (equipment_type)
SELECT DISTINCT s.equipment_type
FROM staging.stg_healthcare_records s
WHERE s.staging_id > :from_id AND s.staging_id <= :to_id
  AND s.dq_status <> 'rejected'
  AND s.equipment_type IS NOT NULL
ON CONFLICT (equipment_type) DO NOTHING;
