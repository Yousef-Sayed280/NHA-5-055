-- Type-1 dimension: the latest row wins; NULLs do not erase known values.
INSERT INTO warehouse.dim_diagnosis AS d (icd10_code, diagnosis_display, diagnosis_category)
SELECT DISTINCT ON (s.icd10_code)
    s.icd10_code, s.diagnosis_display, s.diagnosis_category
FROM staging.stg_healthcare_records s
WHERE s.staging_id > :from_id AND s.staging_id <= :to_id
  AND s.dq_status <> 'rejected'
  AND s.icd10_code IS NOT NULL
ORDER BY s.icd10_code, s.staging_id DESC
ON CONFLICT (icd10_code) DO UPDATE SET
    diagnosis_display  = COALESCE(EXCLUDED.diagnosis_display, d.diagnosis_display),
    diagnosis_category = COALESCE(EXCLUDED.diagnosis_category, d.diagnosis_category)
WHERE (d.diagnosis_display, d.diagnosis_category) IS DISTINCT FROM (
    COALESCE(EXCLUDED.diagnosis_display, d.diagnosis_display),
    COALESCE(EXCLUDED.diagnosis_category, d.diagnosis_category));
