-- One row per (encounter, nurse, surgeon); the latest staging row wins.
-- nurse_key / surgeon_key can be NULL; the unique constraint is
-- NULLS NOT DISTINCT (PostgreSQL 15+), so ON CONFLICT still matches.
WITH c AS (
    SELECT DISTINCT ON (s.encounter_id, s.nurse_emp_id, s.surgeon_emp_id) s.*
    FROM staging.stg_healthcare_records s
    WHERE s.staging_id > :from_id AND s.staging_id <= :to_id
      AND s.dq_status <> 'rejected'
      AND (s.nurse_emp_id IS NOT NULL OR s.surgeon_emp_id IS NOT NULL)
    ORDER BY s.encounter_id, s.nurse_emp_id, s.surgeon_emp_id, s.staging_id DESC
)
INSERT INTO warehouse.fact_workforce (
    encounter_id, nurse_key, surgeon_key, nurse_tenure_years, nurse_fte,
    shift_hours, patients_per_nurse_ratio, overtime_hours,
    burnout_exhaustion_mbi, burnout_cynicism_mbi, turnover_risk_index
)
SELECT
    c.encounter_id, n.nurse_key, sg.surgeon_key, c.nurse_tenure_years,
    c.nurse_fte, c.shift_hours, c.patients_per_nurse_ratio, c.overtime_hours,
    c.burnout_exhaustion_mbi, c.burnout_cynicism_mbi, c.turnover_risk_index
FROM c
JOIN warehouse.fact_encounters e     ON e.encounter_id     = c.encounter_id
LEFT JOIN warehouse.dim_nurse n      ON n.nurse_emp_id     = c.nurse_emp_id
LEFT JOIN warehouse.dim_surgeon sg   ON sg.surgeon_emp_id  = c.surgeon_emp_id
ON CONFLICT ON CONSTRAINT uq_fact_workforce DO UPDATE SET
    nurse_tenure_years       = EXCLUDED.nurse_tenure_years,
    nurse_fte                = EXCLUDED.nurse_fte,
    shift_hours              = EXCLUDED.shift_hours,
    patients_per_nurse_ratio = EXCLUDED.patients_per_nurse_ratio,
    overtime_hours           = EXCLUDED.overtime_hours,
    burnout_exhaustion_mbi   = EXCLUDED.burnout_exhaustion_mbi,
    burnout_cynicism_mbi     = EXCLUDED.burnout_cynicism_mbi,
    turnover_risk_index      = EXCLUDED.turnover_risk_index;
