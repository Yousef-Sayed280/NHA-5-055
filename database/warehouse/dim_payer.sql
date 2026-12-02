INSERT INTO warehouse.dim_payer (payer_name)
SELECT DISTINCT s.payer
FROM staging.stg_healthcare_records s
WHERE s.staging_id > :from_id AND s.staging_id <= :to_id
  AND s.dq_status <> 'rejected'
  AND s.payer IS NOT NULL
ON CONFLICT (payer_name) DO NOTHING;
