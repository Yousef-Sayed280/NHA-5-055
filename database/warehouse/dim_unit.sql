INSERT INTO warehouse.dim_unit (unit_name)
SELECT DISTINCT s.unit_assigned
FROM staging.stg_healthcare_records s
WHERE s.staging_id > :from_id AND s.staging_id <= :to_id
  AND s.dq_status <> 'rejected'
  AND s.unit_assigned IS NOT NULL
ON CONFLICT (unit_name) DO NOTHING;
