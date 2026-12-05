-- Type-1 dimension: the latest row wins; NULLs do not erase known values.
INSERT INTO warehouse.dim_procedure AS d (cpt_code, procedure_display)
SELECT DISTINCT ON (s.cpt_code)
    s.cpt_code, s.procedure_display
FROM staging.stg_healthcare_records s
WHERE s.staging_id > :from_id AND s.staging_id <= :to_id
  AND s.dq_status <> 'rejected'
  AND s.cpt_code IS NOT NULL
ORDER BY s.cpt_code, s.staging_id DESC
ON CONFLICT (cpt_code) DO UPDATE SET
    procedure_display = COALESCE(EXCLUDED.procedure_display, d.procedure_display)
WHERE d.procedure_display IS DISTINCT FROM
      COALESCE(EXCLUDED.procedure_display, d.procedure_display);
