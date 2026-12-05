-- =====================================================================
-- Healthcare Data Warehouse - full schema (raw -> staging -> warehouse)
--
-- Runs automatically ONCE when the Postgres volume is empty (fresh clone
-- or after "docker compose down -v"). pipeline.py also applies it at the
-- start of every run, so it must stay idempotent (IF NOT EXISTS,
-- CREATE OR REPLACE, ON CONFLICT DO NOTHING).
-- =====================================================================

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS warehouse;

-- =====================================================================
-- RAW: one JSONB row per CSV row, plus load-control tables
-- =====================================================================

CREATE TABLE IF NOT EXISTS raw.ingestion_control (
    source_file         TEXT        PRIMARY KEY,
    last_processed_row  BIGINT      NOT NULL DEFAULT 0,
    total_rows_loaded   BIGINT      NOT NULL DEFAULT 0,
    status              VARCHAR(20) NOT NULL DEFAULT 'pending',
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT chk_ingestion_control_status
        CHECK (status IN ('pending', 'running', 'completed', 'failed'))
);

CREATE TABLE IF NOT EXISTS raw.ingestion_batches (
    batch_id       BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_file    TEXT        NOT NULL,
    start_row      BIGINT      NOT NULL,
    end_row        BIGINT      NOT NULL,
    rows_loaded    BIGINT      NOT NULL DEFAULT 0,
    status         VARCHAR(20) NOT NULL,
    started_at     TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    completed_at   TIMESTAMPTZ,
    error_message  TEXT,
    CONSTRAINT chk_ingestion_batches_status
        CHECK (status IN ('processing', 'completed', 'failed'))
);

CREATE TABLE IF NOT EXISTS raw.healthcare_records (
    record_id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_file        TEXT        NOT NULL,
    source_row_number  BIGINT      NOT NULL,
    batch_id           BIGINT      NOT NULL REFERENCES raw.ingestion_batches (batch_id),
    payload            JSONB       NOT NULL,
    ingested_at        TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT uq_source_record UNIQUE (source_file, source_row_number)
);

-- =====================================================================
-- STAGING: cleansing helpers
--
-- "Safe casts": a value that cannot be converted returns NULL instead of
-- raising an error, so one bad value never stops a load. The caller
-- (ingestion/cleansing_rules.py) records every such value in dq_issues.
-- Inputs are expected to be already trimmed by staging.clean_text().
-- All are simple one-expression SQL functions so the planner inlines them.
-- =====================================================================

-- Trim spaces/tabs/newlines; empty strings and "no value" words -> NULL
CREATE OR REPLACE FUNCTION staging.clean_text(v TEXT) RETURNS TEXT
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
    SELECT CASE
        WHEN lower(btrim(v, E' \t\r\n'))
             IN ('', 'na', 'n/a', '#n/a', 'nan', 'null', 'none') THEN NULL
        ELSE btrim(v, E' \t\r\n')
    END
$$;

-- Plain decimal number (no thousands separators, no NaN/Infinity)
CREATE OR REPLACE FUNCTION staging.to_num(v TEXT) RETURNS NUMERIC
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
    SELECT CASE WHEN v ~ '^[+-]?([0-9]+([.][0-9]*)?|[.][0-9]+)([eE][+-]?[0-9]{1,3})?$'
                THEN v::numeric END
$$;

-- Whole number. "3" and "3.0" are valid; "3.7" is not (never rounded)
CREATE OR REPLACE FUNCTION staging.to_int(v TEXT) RETURNS BIGINT
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
    SELECT CASE WHEN v ~ '^[+-]?[0-9]{1,15}([.]0*)?$'
                THEN v::numeric::bigint END
$$;

-- 1/0, true/false, t/f, yes/no, y/n (any case)
CREATE OR REPLACE FUNCTION staging.to_bool(v TEXT) RETURNS BOOLEAN
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
    SELECT CASE
        WHEN lower(v) IN ('1', '1.0', 'true', 't', 'yes', 'y')  THEN TRUE
        WHEN lower(v) IN ('0', '0.0', 'false', 'f', 'no', 'n') THEN FALSE
    END
$$;

-- ISO date-time: YYYY-MM-DD[ T]HH:MI[:SS[.ffffff]] (or a bare date).
-- The format check rejects 'now', 'epoch', time zones and ambiguous
-- formats; pg_input_is_valid (PostgreSQL 16+) rejects dates like 02-30.
CREATE OR REPLACE FUNCTION staging.to_ts(v TEXT) RETURNS TIMESTAMP
LANGUAGE sql STABLE PARALLEL SAFE AS $$
    SELECT CASE WHEN v ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}([ T][0-9]{2}:[0-9]{2}(:[0-9]{2}([.][0-9]{1,6})?)?)?$'
                 AND pg_input_is_valid(v, 'timestamp')
                THEN v::timestamp END
$$;

-- ISO date: YYYY-MM-DD
CREATE OR REPLACE FUNCTION staging.to_dt(v TEXT) RETURNS DATE
LANGUAGE sql STABLE PARALLEL SAFE AS $$
    SELECT CASE WHEN v ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}$'
                 AND pg_input_is_valid(v, 'date')
                THEN v::date END
$$;

-- =====================================================================
-- STAGING: cleansed, typed copy of each raw row
--
-- Built by ingestion/raw_to_staging.py using the rules in
-- ingestion/cleansing_rules.py. Column names match the CSV; the types
-- here MUST match those rules (checked at the start of every run).
--
--   staging_id   increasing number across all source files; the warehouse
--                loads by staging_id range (watermark per step)
--   dq_issues    every problem found in the row, e.g. 'invalid:age',
--                'out_of_range:spo2_pct', 'missing:patient_id'
--   dq_status    clean    = no issues
--                warning  = loaded to the warehouse, bad values set to NULL
--                rejected = not loaded (no encounter_id)
-- =====================================================================

CREATE TABLE IF NOT EXISTS staging.stg_healthcare_records (
    staging_id                         BIGINT GENERATED ALWAYS AS IDENTITY,
    patient_id                         TEXT,
    birth_year                         SMALLINT,
    age                                SMALLINT,
    sex                                TEXT,
    race_ethnicity                     TEXT,
    state                              TEXT,
    encounter_id                       TEXT,
    icd10_code                         TEXT,
    diagnosis_display                  TEXT,
    diagnosis_category                 TEXT,
    severity_index                     NUMERIC,
    comorbidity_count                  SMALLINT,
    has_diabetes                       BOOLEAN,
    has_hypertension                   BOOLEAN,
    has_chf                            BOOLEAN,
    sbp_mmhg                           NUMERIC,
    dbp_mmhg                           NUMERIC,
    heart_rate_bpm                     NUMERIC,
    spo2_pct                           NUMERIC,
    temperature_f                      NUMERIC,
    bmi                                NUMERIC,
    respiratory_rate                   SMALLINT,
    hba1c_pct                          NUMERIC,
    glucose_mg_dl                      NUMERIC,
    creatinine_mg_dl                   NUMERIC,
    wbc_10e3_ul                        NUMERIC,
    nt_probnp_pg_ml                    INTEGER,
    medication_adherence_pdc           NUMERIC,
    readmission_30d_flag               BOOLEAN,
    hai_flag                           BOOLEAN,
    follow_up_within_48h_flag          BOOLEAN,
    triage_timestamp                   TIMESTAMP,
    physician_assessment_timestamp     TIMESTAMP,
    admit_timestamp                    TIMESTAMP,
    bed_request_time                   TIMESTAMP,
    bed_assign_time                    TIMESTAMP,
    unit_assigned                      TEXT,
    bed_occupancy_pct                  NUMERIC,
    cpt_code                           TEXT,
    procedure_display                  TEXT,
    or_start                           TIMESTAMP,
    or_end                             TIMESTAMP,
    actual_or_minutes                  SMALLINT,
    or_turnover_minutes                SMALLINT,
    los_days                           SMALLINT,
    discharge_timestamp                TIMESTAMP,
    safety_incident_flag               BOOLEAN,
    incident_type                      TEXT,
    incident_severity                  TEXT,
    claim_id                           TEXT,
    payer                              TEXT,
    npi_billing                        TEXT,
    drg_weight                         NUMERIC,
    submitted_charge_usd               NUMERIC,
    allowed_amount_usd                 NUMERIC,
    patient_responsibility_usd         NUMERIC,
    fraud_upcoding_flag                BOOLEAN,
    fraud_duplicate_flag               BOOLEAN,
    fraud_unbundling_flag              BOOLEAN,
    claim_denial_flag                  BOOLEAN,
    denial_reason_code                 TEXT,
    equipment_type                     TEXT,
    equipment_usage_minutes            SMALLINT,
    consumable_supply_cost_usd         NUMERIC,
    nurse_emp_id                       TEXT,
    nurse_role                         TEXT,
    nurse_unit                         TEXT,
    nurse_tenure_years                 NUMERIC,
    nurse_fte                          NUMERIC,
    surgeon_emp_id                     TEXT,
    surgeon_specialty                  TEXT,
    shift_hours                        SMALLINT,
    patients_per_nurse_ratio           SMALLINT,
    overtime_hours                     NUMERIC,
    burnout_exhaustion_mbi             NUMERIC,
    burnout_cynicism_mbi               NUMERIC,
    turnover_risk_index                NUMERIC,
    cahps_nurse_communication          NUMERIC,
    cahps_doctor_communication         NUMERIC,
    cahps_responsiveness               NUMERIC,
    cahps_pain_management              NUMERIC,
    cahps_discharge_info               NUMERIC,
    cahps_care_transition              NUMERIC,
    cahps_cleanliness                  NUMERIC,
    cahps_quietness                    NUMERIC,
    telehealth_used_flag               BOOLEAN,
    appointment_request_date           DATE,
    patient_reported_wait_time_mins    SMALLINT,
    surgical_kit_id                    TEXT,
    kit_name                           TEXT,
    kit_unit_cost_usd                  NUMERIC,
    kit_current_stock                  SMALLINT,
    kit_reorder_point                  SMALLINT,
    kit_lead_time_days                 SMALLINT,
    kit_expiration_date                DATE,
    stockout_risk_flag                 BOOLEAN,
    weekly_procedure_volume            INTEGER,
    projected_demand_4wk               INTEGER,
    days_of_supply                     NUMERIC,
    hedis_hba1c_tested                 BOOLEAN,
    hedis_hba1c_poor_control           BOOLEAN,
    pdsa_cycle_id                      TEXT,
    himss_emram_stage                  SMALLINT,
    dq_issues                          TEXT[]      NOT NULL DEFAULT '{}',
    dq_status                          TEXT        NOT NULL,
    source_file                        TEXT        NOT NULL,
    source_row_number                  BIGINT      NOT NULL,
    ingested_at                        TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (source_file, source_row_number),
    CONSTRAINT uq_stg_staging_id UNIQUE (staging_id),
    CONSTRAINT chk_stg_dq_status CHECK (dq_status IN ('clean', 'warning', 'rejected'))
);

-- Small index: only rows with problems (used by the quality report)
CREATE INDEX IF NOT EXISTS ix_stg_dq_problems
    ON staging.stg_healthcare_records (dq_status)
    WHERE dq_status <> 'clean';

CREATE TABLE IF NOT EXISTS staging.etl_execution_log (
    log_id         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    pipeline_name  VARCHAR(100) NOT NULL,
    started_at     TIMESTAMP    NOT NULL,
    completed_at   TIMESTAMP,
    status         VARCHAR(20)  NOT NULL,
    source_rows    BIGINT,
    inserted_rows  BIGINT,
    error_message  TEXT,
    CONSTRAINT chk_etl_execution_status
        CHECK (status IN ('running', 'completed', 'failed'))
);

CREATE TABLE IF NOT EXISTS staging.etl_watermark (
    step_name   VARCHAR(100) PRIMARY KEY,
    last_row    BIGINT      NOT NULL DEFAULT 0,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS staging.data_quality_results (
    check_id    BIGSERIAL PRIMARY KEY,
    checked_at  TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    check_name  TEXT   NOT NULL,
    severity    TEXT   NOT NULL,
    bad_rows    BIGINT NOT NULL,
    status      TEXT   NOT NULL
);

-- =====================================================================
-- WAREHOUSE: dimensions (surrogate keys, insert-only)
-- =====================================================================

CREATE TABLE IF NOT EXISTS warehouse.dim_date (
    date_key      INTEGER  PRIMARY KEY,          -- yyyymmdd
    full_date     DATE     NOT NULL UNIQUE,
    year          SMALLINT NOT NULL,
    quarter       SMALLINT NOT NULL,
    month         SMALLINT NOT NULL,
    month_name    TEXT     NOT NULL,
    day           SMALLINT NOT NULL,
    day_of_week   SMALLINT NOT NULL,             -- ISO: 1 = Monday
    day_name      TEXT     NOT NULL,
    week_of_year  SMALLINT NOT NULL,
    is_weekend    BOOLEAN  NOT NULL
);

CREATE TABLE IF NOT EXISTS warehouse.dim_patient (
    patient_key     BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    patient_id      TEXT NOT NULL,
    birth_year      SMALLINT,
    sex             TEXT,
    race_ethnicity  TEXT
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_dim_patient_id ON warehouse.dim_patient (patient_id);

-- "Unknown patient" member: encounters whose patient_id is missing point
-- here (patient_key = -1) instead of being dropped from the warehouse.
INSERT INTO warehouse.dim_patient (patient_key, patient_id)
OVERRIDING SYSTEM VALUE
VALUES (-1, '__UNKNOWN__')
ON CONFLICT DO NOTHING;

CREATE TABLE IF NOT EXISTS warehouse.dim_diagnosis (
    diagnosis_key       BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    icd10_code          TEXT NOT NULL,
    diagnosis_display   TEXT,
    diagnosis_category  TEXT
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_dim_diagnosis_code ON warehouse.dim_diagnosis (icd10_code);

CREATE TABLE IF NOT EXISTS warehouse.dim_procedure (
    procedure_key      BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    cpt_code           TEXT NOT NULL,
    procedure_display  TEXT
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_dim_procedure_code ON warehouse.dim_procedure (cpt_code);

CREATE TABLE IF NOT EXISTS warehouse.dim_unit (
    unit_key   BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    unit_name  TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_dim_unit_name ON warehouse.dim_unit (unit_name);

CREATE TABLE IF NOT EXISTS warehouse.dim_payer (
    payer_key   BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    payer_name  TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_dim_payer_name ON warehouse.dim_payer (payer_name);

CREATE TABLE IF NOT EXISTS warehouse.dim_equipment (
    equipment_key   BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    equipment_type  TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_dim_equipment_type ON warehouse.dim_equipment (equipment_type);

CREATE TABLE IF NOT EXISTS warehouse.dim_nurse (
    nurse_key     BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    nurse_emp_id  TEXT NOT NULL,
    nurse_role    TEXT,
    nurse_unit    TEXT
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_dim_nurse_emp_id ON warehouse.dim_nurse (nurse_emp_id);

CREATE TABLE IF NOT EXISTS warehouse.dim_surgeon (
    surgeon_key        BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    surgeon_emp_id     TEXT NOT NULL,
    surgeon_specialty  TEXT
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_dim_surgeon_emp_id ON warehouse.dim_surgeon (surgeon_emp_id);

CREATE TABLE IF NOT EXISTS warehouse.dim_surgical_kit (
    surgical_kit_key  BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    surgical_kit_id   TEXT NOT NULL,
    kit_name          TEXT
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_dim_surgical_kit_id ON warehouse.dim_surgical_kit (surgical_kit_id);

-- =====================================================================
-- WAREHOUSE: facts
-- =====================================================================

-- Hub fact: one row per encounter
CREATE TABLE IF NOT EXISTS warehouse.fact_encounters (
    encounter_id                    TEXT PRIMARY KEY,
    patient_key                     BIGINT NOT NULL REFERENCES warehouse.dim_patient (patient_key),
    diagnosis_key                   BIGINT REFERENCES warehouse.dim_diagnosis (diagnosis_key),
    procedure_key                   BIGINT REFERENCES warehouse.dim_procedure (procedure_key),
    unit_key                        BIGINT REFERENCES warehouse.dim_unit (unit_key),
    triage_date_key                 INTEGER REFERENCES warehouse.dim_date (date_key),
    assessment_date_key             INTEGER REFERENCES warehouse.dim_date (date_key),
    admission_date_key              INTEGER REFERENCES warehouse.dim_date (date_key),
    discharge_date_key              INTEGER REFERENCES warehouse.dim_date (date_key),
    or_start_date_key               INTEGER REFERENCES warehouse.dim_date (date_key),
    or_end_date_key                 INTEGER REFERENCES warehouse.dim_date (date_key),
    state                           TEXT,
    age                             SMALLINT,
    severity_index                  NUMERIC,
    comorbidity_count               SMALLINT,
    has_diabetes                    BOOLEAN,
    has_hypertension                BOOLEAN,
    has_chf                         BOOLEAN,
    sbp_mmhg                        NUMERIC,
    dbp_mmhg                        NUMERIC,
    heart_rate_bpm                  NUMERIC,
    spo2_pct                        NUMERIC,
    temperature_f                   NUMERIC,
    bmi                             NUMERIC,
    respiratory_rate                SMALLINT,
    hba1c_pct                       NUMERIC,
    glucose_mg_dl                   NUMERIC,
    creatinine_mg_dl                NUMERIC,
    wbc_10e3_ul                     NUMERIC,
    nt_probnp_pg_ml                 INTEGER,
    medication_adherence_pdc        NUMERIC,
    readmission_30d_flag            BOOLEAN,
    hai_flag                        BOOLEAN,
    follow_up_within_48h_flag       BOOLEAN,
    triage_timestamp                TIMESTAMP,
    physician_assessment_timestamp  TIMESTAMP,
    admit_timestamp                 TIMESTAMP,
    bed_request_time                TIMESTAMP,
    bed_assign_time                 TIMESTAMP,
    bed_occupancy_pct               NUMERIC,
    or_start                        TIMESTAMP,
    or_end                          TIMESTAMP,
    actual_or_minutes               SMALLINT,
    or_turnover_minutes             SMALLINT,
    los_days                        SMALLINT,
    discharge_timestamp             TIMESTAMP,
    safety_incident_flag            BOOLEAN,
    incident_type                   TEXT,
    incident_severity               TEXT,
    hedis_hba1c_tested              BOOLEAN,
    hedis_hba1c_poor_control        BOOLEAN,
    pdsa_cycle_id                   TEXT,
    himss_emram_stage               SMALLINT
);

CREATE TABLE IF NOT EXISTS warehouse.fact_claims (
    claim_id                    TEXT PRIMARY KEY,
    encounter_id                TEXT NOT NULL REFERENCES warehouse.fact_encounters (encounter_id),
    payer_key                   BIGINT REFERENCES warehouse.dim_payer (payer_key),
    npi_billing                 TEXT,
    drg_weight                  NUMERIC,
    submitted_charge_usd        NUMERIC,
    allowed_amount_usd          NUMERIC,
    patient_responsibility_usd  NUMERIC,
    fraud_upcoding_flag         BOOLEAN,
    fraud_duplicate_flag        BOOLEAN,
    fraud_unbundling_flag       BOOLEAN,
    claim_denial_flag           BOOLEAN,
    denial_reason_code          TEXT
);

CREATE TABLE IF NOT EXISTS warehouse.fact_patient_experience (
    encounter_id                     TEXT PRIMARY KEY REFERENCES warehouse.fact_encounters (encounter_id),
    appointment_request_date_key     INTEGER REFERENCES warehouse.dim_date (date_key),
    cahps_nurse_communication        NUMERIC,
    cahps_doctor_communication       NUMERIC,
    cahps_responsiveness             NUMERIC,
    cahps_pain_management            NUMERIC,
    cahps_discharge_info             NUMERIC,
    cahps_care_transition            NUMERIC,
    cahps_cleanliness                NUMERIC,
    cahps_quietness                  NUMERIC,
    telehealth_used_flag             BOOLEAN,
    patient_reported_wait_time_mins  SMALLINT
);

CREATE TABLE IF NOT EXISTS warehouse.fact_equipment_usage (
    equipment_usage_id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    encounter_id                TEXT   NOT NULL REFERENCES warehouse.fact_encounters (encounter_id),
    equipment_key               BIGINT NOT NULL REFERENCES warehouse.dim_equipment (equipment_key),
    equipment_usage_minutes     SMALLINT,
    consumable_supply_cost_usd  NUMERIC,
    CONSTRAINT uq_fact_equipment_usage UNIQUE (encounter_id, equipment_key)
);

CREATE TABLE IF NOT EXISTS warehouse.fact_inventory (
    inventory_id             BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    encounter_id             TEXT   NOT NULL REFERENCES warehouse.fact_encounters (encounter_id),
    surgical_kit_key         BIGINT NOT NULL REFERENCES warehouse.dim_surgical_kit (surgical_kit_key),
    expiration_date_key      INTEGER REFERENCES warehouse.dim_date (date_key),
    kit_unit_cost_usd        NUMERIC,
    kit_current_stock        SMALLINT,
    kit_reorder_point        SMALLINT,
    kit_lead_time_days       SMALLINT,
    stockout_risk_flag       BOOLEAN,
    weekly_procedure_volume  INTEGER,
    projected_demand_4wk     INTEGER,
    days_of_supply           NUMERIC,
    CONSTRAINT uq_fact_inventory UNIQUE (encounter_id, surgical_kit_key)
);

CREATE TABLE IF NOT EXISTS warehouse.fact_workforce (
    workforce_id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    encounter_id              TEXT NOT NULL REFERENCES warehouse.fact_encounters (encounter_id),
    nurse_key                 BIGINT REFERENCES warehouse.dim_nurse (nurse_key),
    surgeon_key               BIGINT REFERENCES warehouse.dim_surgeon (surgeon_key),
    nurse_tenure_years        NUMERIC,
    nurse_fte                 NUMERIC,
    shift_hours               SMALLINT,
    patients_per_nurse_ratio  SMALLINT,
    overtime_hours            NUMERIC,
    burnout_exhaustion_mbi    NUMERIC,
    burnout_cynicism_mbi      NUMERIC,
    turnover_risk_index       NUMERIC,
    -- PostgreSQL 15+: two NULL keys count as equal, so no duplicates.
    CONSTRAINT uq_fact_workforce UNIQUE NULLS NOT DISTINCT (encounter_id, nurse_key, surgeon_key)
);
