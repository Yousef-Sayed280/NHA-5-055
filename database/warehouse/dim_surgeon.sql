-- Type-1 dimension: the latest row wins; NULLs do not erase known values.
INSERT INTO warehouse.dim_surgeon AS d (surgeon_emp_id, surgeon_specialty)
SELECT DISTINCT ON (s.surgeon_emp_id)
    s.surgeon_emp_id, s.surgeon_specialty
FROM staging.stg_healthcare_records s
WHERE s.staging_id > :from_id AND s.staging_id <= :to_id
  AND s.dq_status <> 'rejected'
  AND s.surgeon_emp_id IS NOT NULL
ORDER BY s.surgeon_emp_id, s.staging_id DESC
ON CONFLICT (surgeon_emp_id) DO UPDATE SET
    surgeon_specialty = COALESCE(EXCLUDED.surgeon_specialty, d.surgeon_specialty)
WHERE d.surgeon_specialty IS DISTINCT FROM
      COALESCE(EXCLUDED.surgeon_specialty, d.surgeon_specialty);
