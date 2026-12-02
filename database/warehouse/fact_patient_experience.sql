-- One row per encounter; the latest staging row wins.
WITH c AS (
    SELECT DISTINCT ON (s.encounter_id) s.*
    FROM staging.stg_healthcare_records s
    WHERE s.staging_id > :from_id AND s.staging_id <= :to_id
      AND s.dq_status <> 'rejected'
    ORDER BY s.encounter_id, s.staging_id DESC
)
INSERT INTO warehouse.fact_patient_experience (
    encounter_id, appointment_request_date_key,
    cahps_nurse_communication, cahps_doctor_communication,
    cahps_responsiveness, cahps_pain_management, cahps_discharge_info,
    cahps_care_transition, cahps_cleanliness, cahps_quietness,
    telehealth_used_flag, patient_reported_wait_time_mins
)
SELECT
    c.encounter_id,
    to_char(c.appointment_request_date, 'YYYYMMDD')::int,
    c.cahps_nurse_communication, c.cahps_doctor_communication,
    c.cahps_responsiveness, c.cahps_pain_management, c.cahps_discharge_info,
    c.cahps_care_transition, c.cahps_cleanliness, c.cahps_quietness,
    c.telehealth_used_flag, c.patient_reported_wait_time_mins
FROM c
JOIN warehouse.fact_encounters e ON e.encounter_id = c.encounter_id
ON CONFLICT (encounter_id) DO UPDATE SET
    appointment_request_date_key    = EXCLUDED.appointment_request_date_key,
    cahps_nurse_communication       = EXCLUDED.cahps_nurse_communication,
    cahps_doctor_communication      = EXCLUDED.cahps_doctor_communication,
    cahps_responsiveness            = EXCLUDED.cahps_responsiveness,
    cahps_pain_management           = EXCLUDED.cahps_pain_management,
    cahps_discharge_info            = EXCLUDED.cahps_discharge_info,
    cahps_care_transition           = EXCLUDED.cahps_care_transition,
    cahps_cleanliness               = EXCLUDED.cahps_cleanliness,
    cahps_quietness                 = EXCLUDED.cahps_quietness,
    telehealth_used_flag            = EXCLUDED.telehealth_used_flag,
    patient_reported_wait_time_mins = EXCLUDED.patient_reported_wait_time_mins;
