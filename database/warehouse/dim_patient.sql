-- Type-1 dimension: the latest row wins; a missing (NULL) attribute in a
-- newer row does not erase a value that is already known.
INSERT INTO warehouse.dim_patient AS d (patient_id, birth_year, sex, race_ethnicity)
SELECT DISTINCT ON (s.patient_id)
    s.patient_id, s.birth_year, s.sex, s.race_ethnicity
FROM staging.stg_healthcare_records s
WHERE s.staging_id > :from_id AND s.staging_id <= :to_id
  AND s.dq_status <> 'rejected'
  AND s.patient_id IS NOT NULL
ORDER BY s.patient_id, s.staging_id DESC
ON CONFLICT (patient_id) DO UPDATE SET
    birth_year     = COALESCE(EXCLUDED.birth_year, d.birth_year),
    sex            = COALESCE(EXCLUDED.sex, d.sex),
    race_ethnicity = COALESCE(EXCLUDED.race_ethnicity, d.race_ethnicity)
WHERE (d.birth_year, d.sex, d.race_ethnicity) IS DISTINCT FROM (
    COALESCE(EXCLUDED.birth_year, d.birth_year),
    COALESCE(EXCLUDED.sex, d.sex),
    COALESCE(EXCLUDED.race_ethnicity, d.race_ethnicity));
