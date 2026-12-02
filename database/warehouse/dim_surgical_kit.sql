-- Type-1 dimension: the latest row wins; NULLs do not erase known values.
INSERT INTO warehouse.dim_surgical_kit AS d (surgical_kit_id, kit_name)
SELECT DISTINCT ON (s.surgical_kit_id)
    s.surgical_kit_id, s.kit_name
FROM staging.stg_healthcare_records s
WHERE s.staging_id > :from_id AND s.staging_id <= :to_id
  AND s.dq_status <> 'rejected'
  AND s.surgical_kit_id IS NOT NULL
ORDER BY s.surgical_kit_id, s.staging_id DESC
ON CONFLICT (surgical_kit_id) DO UPDATE SET
    kit_name = COALESCE(EXCLUDED.kit_name, d.kit_name)
WHERE d.kit_name IS DISTINCT FROM COALESCE(EXCLUDED.kit_name, d.kit_name);
