"""
Data cleansing rules for raw -> staging.

Every CSV column is listed once in COLUMNS with:
    kind   how the text value is cleaned / converted (see KINDS)
    lo/hi  optional valid range; a value outside it is set to NULL

What cleansing does to every row
- Text is trimmed; empty strings and words such as NA or NULL become NULL.
- IDs and codes are upper-cased (encounter_id, a UUID, is lower-cased),
  so 'k35.80 ' and 'K35.80' become the same diagnosis.
- Numbers, booleans, dates and timestamps are converted with safe casts
  (database/init/01_schema.sql): a value that cannot be converted becomes
  NULL and is recorded as 'invalid:<column>'.
- Values outside the column's range become NULL: 'out_of_range:<column>'.
- Required fields: no encounter_id -> row is 'rejected' (kept in staging,
  not loaded to the warehouse); no patient_id -> 'missing:patient_id'
  (loaded against the "unknown patient").
- Cross-field checks only flag the row and keep the values
  ('inconsistent:<rule>').

The original text of every row stays in raw.healthcare_records.payload,
so any NULL set here can be traced back to what the source sent.

If you change a column's kind, also change its type in
database/init/01_schema.sql and run "python pipeline.py --rebuild".
"""

from dataclasses import dataclass
from typing import Optional


# kind -> (type in staging as information_schema reports it,
#          SQL expression over the cleaned text {v})
KINDS = {
    "text":  ("text",     "{v}"),
    "upper": ("text",     "upper({v})"),
    "lower": ("text",     "lower({v})"),
    "sex":   ("text",     "CASE lower({v}) WHEN 'm' THEN 'male' WHEN 'f' THEN 'female' "
                          "ELSE lower({v}) END"),
    "num":   ("numeric",  "staging.to_num({v})"),
    "int2":  ("smallint", "staging.to_int({v})"),
    "int4":  ("integer",  "staging.to_int({v})"),
    "bool":  ("boolean",  "staging.to_bool({v})"),
    "ts":    ("timestamp without time zone", "staging.to_ts({v})"),
    "date":  ("date",     "staging.to_dt({v})"),
}

TEXT_KINDS = {"text", "upper", "lower", "sex"}

# Limits every value of a kind must respect (stops the SMALLINT/INTEGER
# cast from overflowing, and catches years like 0204 or 9999).
KIND_LIMITS = {
    "int2": ("-32768", "32767"),
    "int4": ("-2147483648", "2147483647"),
    "ts":   ("'1900-01-01'::timestamp", "'2100-01-01'::timestamp"),
    "date": ("'1900-01-01'::date", "'2100-01-01'::date"),
}


@dataclass(frozen=True)
class Column:
    name: str
    kind: str
    lo: Optional[float] = None
    hi: Optional[float] = None


C = Column

COLUMNS = [
    # ---- patient ----
    C("patient_id", "upper"),
    C("birth_year", "int2", 1900, 2100),
    C("age", "int2", 0, 120),
    C("sex", "sex"),
    C("race_ethnicity", "text"),
    C("state", "upper"),
    # ---- encounter / diagnosis ----
    C("encounter_id", "lower"),
    C("icd10_code", "upper"),
    C("diagnosis_display", "text"),
    C("diagnosis_category", "upper"),
    C("severity_index", "num", 0),
    C("comorbidity_count", "int2", 0),
    C("has_diabetes", "bool"),
    C("has_hypertension", "bool"),
    C("has_chf", "bool"),
    # ---- vitals and labs (wide physiological limits) ----
    C("sbp_mmhg", "num", 30, 350),
    C("dbp_mmhg", "num", 10, 250),
    C("heart_rate_bpm", "num", 10, 350),
    C("spo2_pct", "num", 0, 100),
    C("temperature_f", "num", 75, 115),
    C("bmi", "num", 5, 150),
    C("respiratory_rate", "int2", 0, 100),
    C("hba1c_pct", "num", 2, 25),
    C("glucose_mg_dl", "num", 5, 3000),
    C("creatinine_mg_dl", "num", 0, 50),
    C("wbc_10e3_ul", "num", 0, 1000),
    C("nt_probnp_pg_ml", "int4", 0),
    C("medication_adherence_pdc", "num", 0, 1),
    C("readmission_30d_flag", "bool"),
    C("hai_flag", "bool"),
    C("follow_up_within_48h_flag", "bool"),
    # ---- timeline / bed / OR ----
    C("triage_timestamp", "ts"),
    C("physician_assessment_timestamp", "ts"),
    C("admit_timestamp", "ts"),
    C("bed_request_time", "ts"),
    C("bed_assign_time", "ts"),
    C("unit_assigned", "text"),
    C("bed_occupancy_pct", "num", 0),
    C("cpt_code", "upper"),
    C("procedure_display", "text"),
    C("or_start", "ts"),
    C("or_end", "ts"),
    C("actual_or_minutes", "int2", 0),
    C("or_turnover_minutes", "int2", 0),
    C("los_days", "int2", 0),
    C("discharge_timestamp", "ts"),
    C("safety_incident_flag", "bool"),
    C("incident_type", "text"),
    C("incident_severity", "text"),
    # ---- claim ----
    C("claim_id", "upper"),
    C("payer", "text"),
    C("npi_billing", "text"),
    C("drg_weight", "num", 0),
    C("submitted_charge_usd", "num", 0),
    C("allowed_amount_usd", "num", 0),
    C("patient_responsibility_usd", "num", 0),
    C("fraud_upcoding_flag", "bool"),
    C("fraud_duplicate_flag", "bool"),
    C("fraud_unbundling_flag", "bool"),
    C("claim_denial_flag", "bool"),
    C("denial_reason_code", "upper"),
    # ---- equipment ----
    C("equipment_type", "text"),
    C("equipment_usage_minutes", "int2", 0),
    C("consumable_supply_cost_usd", "num", 0),
    # ---- workforce ----
    C("nurse_emp_id", "upper"),
    C("nurse_role", "text"),
    C("nurse_unit", "text"),
    C("nurse_tenure_years", "num", 0),
    C("nurse_fte", "num", 0),
    C("surgeon_emp_id", "upper"),
    C("surgeon_specialty", "text"),
    C("shift_hours", "int2", 0, 24),
    C("patients_per_nurse_ratio", "int2", 0),
    C("overtime_hours", "num", 0),
    C("burnout_exhaustion_mbi", "num", 0),
    C("burnout_cynicism_mbi", "num", 0),
    C("turnover_risk_index", "num", 0),
    # ---- patient experience ----
    C("cahps_nurse_communication", "num", 0),
    C("cahps_doctor_communication", "num", 0),
    C("cahps_responsiveness", "num", 0),
    C("cahps_pain_management", "num", 0),
    C("cahps_discharge_info", "num", 0),
    C("cahps_care_transition", "num", 0),
    C("cahps_cleanliness", "num", 0),
    C("cahps_quietness", "num", 0),
    C("telehealth_used_flag", "bool"),
    C("appointment_request_date", "date"),
    C("patient_reported_wait_time_mins", "int2", 0),
    # ---- surgical kit inventory ----
    C("surgical_kit_id", "upper"),
    C("kit_name", "upper"),
    C("kit_unit_cost_usd", "num", 0),
    C("kit_current_stock", "int2", 0),
    C("kit_reorder_point", "int2", 0),
    C("kit_lead_time_days", "int2", 0),
    C("kit_expiration_date", "date"),
    C("stockout_risk_flag", "bool"),
    C("weekly_procedure_volume", "int4", 0),
    C("projected_demand_4wk", "int4", 0),
    C("days_of_supply", "num", 0),
    # ---- quality programs ----
    C("hedis_hba1c_tested", "bool"),
    C("hedis_hba1c_poor_control", "bool"),
    C("pdsa_cycle_id", "upper"),
    C("himss_emram_stage", "int2", 0, 7),
]

# Raw payload key of a CSV row with the wrong number of fields. Such a row
# has no usable columns, so it is rejected with the issue 'malformed_row'.
MALFORMED_KEY = "_malformed_fields"

# Row is rejected (kept in staging, not loaded to the warehouse) without it
REJECT_IF_MISSING = "encounter_id"

# Row is flagged (but still loaded) when these are missing
WARN_IF_MISSING = ["patient_id"]

# Cross-field rules: (name, SQL condition over the converted values t.*)
# The row is flagged 'inconsistent:<name>'; the values are kept.
CONSISTENCY_RULES = [
    ("discharge_before_admit", "t.discharge_timestamp < t.admit_timestamp"),
    ("or_end_before_or_start", "t.or_end < t.or_start"),
    ("bed_assign_before_request", "t.bed_assign_time < t.bed_request_time"),
    ("allowed_above_charge", "t.allowed_amount_usd > t.submitted_charge_usd"),
    ("age_vs_birth_year",
     "abs(extract(year FROM coalesce(t.admit_timestamp, t.triage_timestamp))"
     " - t.birth_year - t.age) > 1"),
]


# --------------------------------------------------------------------------
# SQL generation
# --------------------------------------------------------------------------

def expected_staging_types():
    """{column: information_schema data_type} the staging table must have."""
    return {c.name: KINDS[c.kind][0] for c in COLUMNS}


def _range_condition(column):
    """SQL condition 'value is in range', or None when there is no range."""
    limit = KIND_LIMITS.get(column.kind)
    lo = column.lo if column.lo is not None else (limit[0] if limit else None)
    hi = column.hi if column.hi is not None else (limit[1] if limit else None)

    parts = []
    if lo is not None:
        parts.append(f"t.{column.name} >= {lo}")
    if hi is not None:
        parts.append(f"t.{column.name} <= {hi}")
    return " AND ".join(parts) or None


def build_staging_insert_sql():
    """
    INSERT ... SELECT that cleanses one range of raw rows into staging.
    Parameters: :source_file, :range_start, :range_end (source_row_number).

    Query layers (inside out)
      j    the JSON payload unpacked into text columns in ONE call
           (one "payload ->> 'col'" per column would decompress the
           whole document ~100 times per row: measured about 4x slower)
      v    cleaned (trimmed, '' -> NULL) text of every column
      t    converted values + their cleaned text (<col>__src)
      dq   list of issues of the row
      top  applies ranges, casts to the final type, sets dq_status
    "OFFSET 0" keeps PostgreSQL from inlining a layer into the next one,
    which would repeat every conversion each time it is referenced.
    """
    record_columns = ", ".join(f'"{c.name}" text' for c in COLUMNS)
    v_parts = [f'staging.clean_text(j."{c.name}") AS {c.name}' for c in COLUMNS]
    t_parts, issues, top_parts = [], [], []

    for col in COLUMNS:
        name = col.name
        sql_type, template = KINDS[col.kind]

        if col.kind in TEXT_KINDS:
            t_parts.append(f"{template.format(v=f'v.{name}')} AS {name}")
            top_parts.append(f"t.{name}")
            continue

        t_parts.append(f"v.{name} AS {name}__src")
        t_parts.append(f"{template.format(v=f'v.{name}')} AS {name}")

        issues.append(
            f"CASE WHEN t.{name}__src IS NOT NULL AND t.{name} IS NULL "
            f"THEN 'invalid:{name}' END"
        )

        in_range = _range_condition(col)
        if in_range:
            issues.append(
                f"CASE WHEN NOT ({in_range}) THEN 'out_of_range:{name}' END"
            )
            value = f"CASE WHEN {in_range} THEN t.{name} END"
        else:
            value = f"t.{name}"

        if sql_type in ("smallint", "integer"):
            value = f"({value})::{sql_type}"

        top_parts.append(value)

    issues.append("CASE WHEN t.is_malformed THEN 'malformed_row' END")

    for name in [REJECT_IF_MISSING] + WARN_IF_MISSING:
        issues.append(f"CASE WHEN t.{name} IS NULL THEN 'missing:{name}' END")

    for rule, condition in CONSISTENCY_RULES:
        issues.append(f"CASE WHEN {condition} THEN 'inconsistent:{rule}' END")

    insert_columns = ",\n    ".join(
        [c.name for c in COLUMNS]
        + ["dq_issues", "dq_status", "source_file", "source_row_number"]
    )
    sep = ",\n            "

    return f"""
INSERT INTO staging.stg_healthcare_records (
    {insert_columns}
)
SELECT
    {sep.join(top_parts)},
    dq.issues,
    CASE
        WHEN t.{REJECT_IF_MISSING} IS NULL THEN 'rejected'
        WHEN cardinality(dq.issues) > 0 THEN 'warning'
        ELSE 'clean'
    END,
    t.source_file,
    t.source_row_number
FROM (
    SELECT
        r.source_file,
        r.source_row_number,
        jsonb_exists(r.payload, '{MALFORMED_KEY}') AS is_malformed,
        {sep.join(t_parts)}
    FROM raw.healthcare_records r
    CROSS JOIN LATERAL jsonb_to_record(r.payload) AS j (
        {record_columns}
    )
    CROSS JOIN LATERAL (
        SELECT
            {sep.join(v_parts)}
        OFFSET 0
    ) v
    WHERE r.source_file = :source_file
      AND r.source_row_number > :range_start
      AND r.source_row_number <= :range_end
    OFFSET 0
) t
CROSS JOIN LATERAL (
    SELECT array_remove(ARRAY[
            {sep.join(issues)}
        ]::text[], NULL) AS issues
) dq
ORDER BY t.source_row_number
ON CONFLICT (source_file, source_row_number) DO NOTHING
"""
