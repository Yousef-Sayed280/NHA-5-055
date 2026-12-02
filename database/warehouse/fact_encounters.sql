-- Hub fact: one row per encounter. The latest staging row of an encounter
-- wins (insert, or update when the encounter was loaded before).
-- Encounters without a known patient point to the "unknown patient" (-1).
WITH c AS (
    SELECT DISTINCT ON (s.encounter_id) s.*
    FROM staging.stg_healthcare_records s
    WHERE s.staging_id > :from_id AND s.staging_id <= :to_id
      AND s.dq_status <> 'rejected'
    ORDER BY s.encounter_id, s.staging_id DESC
)
INSERT INTO warehouse.fact_encounters (
    encounter_id, patient_key, diagnosis_key, procedure_key, unit_key,
    triage_date_key, assessment_date_key, admission_date_key,
    discharge_date_key, or_start_date_key, or_end_date_key,
    state, age, severity_index, comorbidity_count,
    has_diabetes, has_hypertension, has_chf,
    sbp_mmhg, dbp_mmhg, heart_rate_bpm, spo2_pct, temperature_f, bmi,
    respiratory_rate, hba1c_pct, glucose_mg_dl, creatinine_mg_dl,
    wbc_10e3_ul, nt_probnp_pg_ml, medication_adherence_pdc,
    readmission_30d_flag, hai_flag, follow_up_within_48h_flag,
    triage_timestamp, physician_assessment_timestamp, admit_timestamp,
    bed_request_time, bed_assign_time, bed_occupancy_pct,
    or_start, or_end, actual_or_minutes, or_turnover_minutes, los_days,
    discharge_timestamp, safety_incident_flag, incident_type,
    incident_severity, hedis_hba1c_tested, hedis_hba1c_poor_control,
    pdsa_cycle_id, himss_emram_stage
)
SELECT
    c.encounter_id,
    COALESCE(p.patient_key, -1),
    dg.diagnosis_key, pr.procedure_key, u.unit_key,
    to_char(c.triage_timestamp, 'YYYYMMDD')::int,
    to_char(c.physician_assessment_timestamp, 'YYYYMMDD')::int,
    to_char(c.admit_timestamp, 'YYYYMMDD')::int,
    to_char(c.discharge_timestamp, 'YYYYMMDD')::int,
    to_char(c.or_start, 'YYYYMMDD')::int,
    to_char(c.or_end, 'YYYYMMDD')::int,
    c.state, c.age, c.severity_index, c.comorbidity_count,
    c.has_diabetes, c.has_hypertension, c.has_chf,
    c.sbp_mmhg, c.dbp_mmhg, c.heart_rate_bpm, c.spo2_pct, c.temperature_f, c.bmi,
    c.respiratory_rate, c.hba1c_pct, c.glucose_mg_dl, c.creatinine_mg_dl,
    c.wbc_10e3_ul, c.nt_probnp_pg_ml, c.medication_adherence_pdc,
    c.readmission_30d_flag, c.hai_flag, c.follow_up_within_48h_flag,
    c.triage_timestamp, c.physician_assessment_timestamp, c.admit_timestamp,
    c.bed_request_time, c.bed_assign_time, c.bed_occupancy_pct,
    c.or_start, c.or_end, c.actual_or_minutes, c.or_turnover_minutes, c.los_days,
    c.discharge_timestamp, c.safety_incident_flag, c.incident_type,
    c.incident_severity, c.hedis_hba1c_tested, c.hedis_hba1c_poor_control,
    c.pdsa_cycle_id, c.himss_emram_stage
FROM c
LEFT JOIN warehouse.dim_patient p     ON p.patient_id  = c.patient_id
LEFT JOIN warehouse.dim_diagnosis dg  ON dg.icd10_code = c.icd10_code
LEFT JOIN warehouse.dim_procedure pr  ON pr.cpt_code   = c.cpt_code
LEFT JOIN warehouse.dim_unit u        ON u.unit_name   = c.unit_assigned
ON CONFLICT (encounter_id) DO UPDATE SET
    patient_key                    = EXCLUDED.patient_key,
    diagnosis_key                  = EXCLUDED.diagnosis_key,
    procedure_key                  = EXCLUDED.procedure_key,
    unit_key                       = EXCLUDED.unit_key,
    triage_date_key                = EXCLUDED.triage_date_key,
    assessment_date_key            = EXCLUDED.assessment_date_key,
    admission_date_key             = EXCLUDED.admission_date_key,
    discharge_date_key             = EXCLUDED.discharge_date_key,
    or_start_date_key              = EXCLUDED.or_start_date_key,
    or_end_date_key                = EXCLUDED.or_end_date_key,
    state                          = EXCLUDED.state,
    age                            = EXCLUDED.age,
    severity_index                 = EXCLUDED.severity_index,
    comorbidity_count              = EXCLUDED.comorbidity_count,
    has_diabetes                   = EXCLUDED.has_diabetes,
    has_hypertension               = EXCLUDED.has_hypertension,
    has_chf                        = EXCLUDED.has_chf,
    sbp_mmhg                       = EXCLUDED.sbp_mmhg,
    dbp_mmhg                       = EXCLUDED.dbp_mmhg,
    heart_rate_bpm                 = EXCLUDED.heart_rate_bpm,
    spo2_pct                       = EXCLUDED.spo2_pct,
    temperature_f                  = EXCLUDED.temperature_f,
    bmi                            = EXCLUDED.bmi,
    respiratory_rate               = EXCLUDED.respiratory_rate,
    hba1c_pct                      = EXCLUDED.hba1c_pct,
    glucose_mg_dl                  = EXCLUDED.glucose_mg_dl,
    creatinine_mg_dl               = EXCLUDED.creatinine_mg_dl,
    wbc_10e3_ul                    = EXCLUDED.wbc_10e3_ul,
    nt_probnp_pg_ml                = EXCLUDED.nt_probnp_pg_ml,
    medication_adherence_pdc       = EXCLUDED.medication_adherence_pdc,
    readmission_30d_flag           = EXCLUDED.readmission_30d_flag,
    hai_flag                       = EXCLUDED.hai_flag,
    follow_up_within_48h_flag      = EXCLUDED.follow_up_within_48h_flag,
    triage_timestamp               = EXCLUDED.triage_timestamp,
    physician_assessment_timestamp = EXCLUDED.physician_assessment_timestamp,
    admit_timestamp                = EXCLUDED.admit_timestamp,
    bed_request_time               = EXCLUDED.bed_request_time,
    bed_assign_time                = EXCLUDED.bed_assign_time,
    bed_occupancy_pct              = EXCLUDED.bed_occupancy_pct,
    or_start                       = EXCLUDED.or_start,
    or_end                         = EXCLUDED.or_end,
    actual_or_minutes              = EXCLUDED.actual_or_minutes,
    or_turnover_minutes            = EXCLUDED.or_turnover_minutes,
    los_days                       = EXCLUDED.los_days,
    discharge_timestamp            = EXCLUDED.discharge_timestamp,
    safety_incident_flag           = EXCLUDED.safety_incident_flag,
    incident_type                  = EXCLUDED.incident_type,
    incident_severity              = EXCLUDED.incident_severity,
    hedis_hba1c_tested             = EXCLUDED.hedis_hba1c_tested,
    hedis_hba1c_poor_control       = EXCLUDED.hedis_hba1c_poor_control,
    pdsa_cycle_id                  = EXCLUDED.pdsa_cycle_id,
    himss_emram_stage              = EXCLUDED.himss_emram_stage;
