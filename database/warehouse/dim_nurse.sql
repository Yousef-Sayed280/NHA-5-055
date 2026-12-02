-- Type-1 dimension: the latest row wins; NULLs do not erase known values.
INSERT INTO warehouse.dim_nurse AS d (nurse_emp_id, nurse_role, nurse_unit)
SELECT DISTINCT ON (s.nurse_emp_id)
    s.nurse_emp_id, s.nurse_role, s.nurse_unit
FROM staging.stg_healthcare_records s
WHERE s.staging_id > :from_id AND s.staging_id <= :to_id
  AND s.dq_status <> 'rejected'
  AND s.nurse_emp_id IS NOT NULL
ORDER BY s.nurse_emp_id, s.staging_id DESC
ON CONFLICT (nurse_emp_id) DO UPDATE SET
    nurse_role = COALESCE(EXCLUDED.nurse_role, d.nurse_role),
    nurse_unit = COALESCE(EXCLUDED.nurse_unit, d.nurse_unit)
WHERE (d.nurse_role, d.nurse_unit) IS DISTINCT FROM (
    COALESCE(EXCLUDED.nurse_role, d.nurse_role),
    COALESCE(EXCLUDED.nurse_unit, d.nurse_unit));
