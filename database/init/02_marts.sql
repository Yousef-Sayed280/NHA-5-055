-- =====================================================================
-- MART: reporting views over the star schema (nothing is stored here).
-- Safe to re-run. Rates are percentages and ignore rows where the flag is
-- unknown (NULL). Each view keeps one grain, so facts are never multiplied.
-- =====================================================================

CREATE SCHEMA IF NOT EXISTS mart;

-- PostgreSQL does not index foreign keys by itself
CREATE INDEX IF NOT EXISTS ix_enc_patient   ON warehouse.fact_encounters (patient_key);
CREATE INDEX IF NOT EXISTS ix_enc_admission ON warehouse.fact_encounters (admission_date_key);
CREATE INDEX IF NOT EXISTS ix_claims_enc    ON warehouse.fact_claims (encounter_id);

-- Monthly activity
CREATE OR REPLACE VIEW mart.vw_monthly_encounters AS
SELECT d.year, d.month, d.month_name,
       COUNT(*)                                             AS encounters,
       COUNT(DISTINCT e.patient_key) FILTER (WHERE e.patient_key <> -1) AS known_patients,
       ROUND(AVG(e.los_days), 2)                            AS avg_los_days,
       ROUND(100 * AVG(e.readmission_30d_flag::int), 2)     AS readmission_rate_pct,
       ROUND(100 * AVG(e.hai_flag::int), 2)                 AS hai_rate_pct,
       ROUND(100 * AVG(e.safety_incident_flag::int), 2)     AS incident_rate_pct
FROM warehouse.fact_encounters e
JOIN warehouse.dim_date d ON d.date_key = e.admission_date_key
GROUP BY d.year, d.month, d.month_name;

-- Clinical outcomes per diagnosis
CREATE OR REPLACE VIEW mart.vw_outcomes_by_diagnosis AS
SELECT dg.icd10_code, dg.diagnosis_display, dg.diagnosis_category,
       COUNT(*)                                             AS encounters,
       ROUND(AVG(e.los_days), 2)                            AS avg_los_days,
       ROUND(AVG(e.severity_index), 3)                      AS avg_severity,
       ROUND(100 * AVG(e.readmission_30d_flag::int), 2)     AS readmission_rate_pct,
       ROUND(100 * AVG(e.hai_flag::int), 2)                 AS hai_rate_pct
FROM warehouse.fact_encounters e
JOIN warehouse.dim_diagnosis dg ON dg.diagnosis_key = e.diagnosis_key
GROUP BY dg.diagnosis_key, dg.icd10_code, dg.diagnosis_display, dg.diagnosis_category;

-- Patient flow per unit (negative intervals are data errors, ignored)
CREATE OR REPLACE VIEW mart.vw_patient_flow_by_unit AS
SELECT u.unit_name,
       COUNT(*)                                             AS encounters,
       ROUND(AVG(e.los_days), 2)                            AS avg_los_days,
       ROUND(AVG(e.bed_occupancy_pct), 2)                   AS avg_bed_occupancy_pct,
       ROUND(AVG(EXTRACT(EPOCH FROM e.physician_assessment_timestamp - e.triage_timestamp) / 60)
             FILTER (WHERE e.physician_assessment_timestamp >= e.triage_timestamp), 1)
                                                            AS avg_triage_to_physician_min,
       ROUND(AVG(EXTRACT(EPOCH FROM e.bed_assign_time - e.bed_request_time) / 60)
             FILTER (WHERE e.bed_assign_time >= e.bed_request_time), 1)
                                                            AS avg_bed_wait_min
FROM warehouse.fact_encounters e
JOIN warehouse.dim_unit u ON u.unit_key = e.unit_key
GROUP BY u.unit_key, u.unit_name;

-- Operating room use per procedure
CREATE OR REPLACE VIEW mart.vw_or_by_procedure AS
SELECT p.cpt_code, p.procedure_display,
       COUNT(*)                                             AS procedures,
       ROUND(AVG(e.actual_or_minutes), 1)                   AS avg_or_minutes,
       ROUND(AVG(e.or_turnover_minutes), 1)                 AS avg_turnover_minutes
FROM warehouse.fact_encounters e
JOIN warehouse.dim_procedure p ON p.procedure_key = e.procedure_key
GROUP BY p.procedure_key, p.cpt_code, p.procedure_display;

-- Claims, denials and fraud flags per payer
CREATE OR REPLACE VIEW mart.vw_claims_by_payer AS
SELECT py.payer_name,
       COUNT(*)                                             AS claims,
       SUM(c.submitted_charge_usd)                          AS submitted_usd,
       SUM(c.allowed_amount_usd)                            AS allowed_usd,
       ROUND(100 * AVG(c.claim_denial_flag::int), 2)        AS denial_rate_pct,
       COUNT(*) FILTER (WHERE c.fraud_upcoding_flag
                           OR c.fraud_duplicate_flag
                           OR c.fraud_unbundling_flag)      AS claims_with_fraud_flag
FROM warehouse.fact_claims c
JOIN warehouse.dim_payer py ON py.payer_key = c.payer_key
GROUP BY py.payer_key, py.payer_name;

-- Staffing and burnout per nurse unit
CREATE OR REPLACE VIEW mart.vw_workforce_by_unit AS
SELECT n.nurse_unit,
       COUNT(*)                                             AS assignments,
       COUNT(DISTINCT w.nurse_key)                          AS nurses,
       ROUND(AVG(w.patients_per_nurse_ratio), 2)            AS avg_patients_per_nurse,
       ROUND(AVG(w.overtime_hours), 2)                      AS avg_overtime_hours,
       ROUND(AVG(w.burnout_exhaustion_mbi), 2)              AS avg_exhaustion,
       ROUND(AVG(w.turnover_risk_index), 3)                 AS avg_turnover_risk
FROM warehouse.fact_workforce w
JOIN warehouse.dim_nurse n ON n.nurse_key = w.nurse_key
GROUP BY n.nurse_unit;

-- Surgical kit stock risk
CREATE OR REPLACE VIEW mart.vw_kit_stock_risk AS
SELECT k.surgical_kit_id, k.kit_name,
       COUNT(*)                                             AS observations,
       ROUND(AVG(i.days_of_supply), 1)                      AS avg_days_of_supply,
       ROUND(100 * AVG(i.stockout_risk_flag::int), 2)       AS stockout_risk_pct,
       ROUND(AVG(i.kit_lead_time_days), 1)                  AS avg_lead_time_days
FROM warehouse.fact_inventory i
JOIN warehouse.dim_surgical_kit k ON k.surgical_kit_key = i.surgical_kit_key
GROUP BY k.surgical_kit_key, k.surgical_kit_id, k.kit_name;

-- Patient experience per unit
CREATE OR REPLACE VIEW mart.vw_experience_by_unit AS
SELECT u.unit_name,
       COUNT(*)                                             AS surveys,
       ROUND(AVG(x.cahps_nurse_communication), 2)           AS nurse_communication,
       ROUND(AVG(x.cahps_doctor_communication), 2)          AS doctor_communication,
       ROUND(AVG(x.cahps_responsiveness), 2)                AS responsiveness,
       ROUND(AVG(x.patient_reported_wait_time_mins), 1)     AS avg_wait_min
FROM warehouse.fact_patient_experience x
JOIN warehouse.fact_encounters e ON e.encounter_id = x.encounter_id
JOIN warehouse.dim_unit u ON u.unit_key = e.unit_key
GROUP BY u.unit_key, u.unit_name;
