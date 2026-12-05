import os
import uuid
from datetime import datetime
import streamlit as st
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

st.set_page_config(page_title="SURGIQ Encounter Entry", layout="centered")
st.title("SURGIQ — Surgical Encounter Data Entry")
st.caption("Validated records write directly to source.surgical_encounters_raw for automated monthly warehouse ingestion.")

engine = create_engine(
    URL.create(
        drivername="postgresql+psycopg",
        username=os.getenv("POSTGRES_USER"),
        password=os.getenv("POSTGRES_PASSWORD"),
        host=os.getenv("POSTGRES_HOST", "db"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        database=os.getenv("POSTGRES_DB"),
    ),
    pool_pre_ping=True,
)


def get_status():
    with engine.connect() as conn:
        total_src = conn.execute(text("SELECT COUNT(*) FROM source.surgical_encounters_raw;")).scalar_one()
        ingested = conn.execute(text("""
            SELECT COALESCE(last_processed_row, 0)
            FROM raw.ingestion_control
            WHERE source_file = 'source.surgical_encounters_raw';
        """)).scalar_one_or_none() or 0
        cols = {
            row[0] for row in conn.execute(text("""
                SELECT column_name
                FROM information_schema.columns
                WHERE table_schema = 'source' AND table_name = 'surgical_encounters_raw';
            """)).all()
        }
    return total_src, ingested, cols


total_src, ingested, valid_cols = get_status()
m1, m2, m3 = st.columns(3)
m1.metric("Source Table Rows", f"{total_src:,}")
m2.metric("Ingested to Warehouse", f"{ingested:,}")
m3.metric("Queued for Next Run", f"{max(total_src - ingested, 0):,}")

with st.form("encounter_form", clear_on_submit=True):
    st.subheader("1. Patient & Admission")
    c1, c2 = st.columns(2)
    patient_id = c1.text_input("Patient ID *", placeholder="e.g., P-104920")
    age = c2.number_input("Age", min_value=0, max_value=120, value=45)
    sex = c1.selectbox("Sex", ["male", "female"])
    unit_assigned = c2.selectbox("Hospital Unit", ["ICU", "OR", "Surgical Ward", "ED", "PACU"])
    admit_date = c1.date_input("Admission Date", value=datetime.today())
    admit_time = c2.time_input("Admission Time", value=datetime.now().time())
    bed_occupancy_pct = st.slider("Unit Bed Occupancy (%)", min_value=0, max_value=100, value=82)

    st.subheader("2. Diagnosis & Operating Room")
    c3, c4 = st.columns(2)
    icd10_code = c3.text_input("ICD-10 Code", placeholder="e.g., K35.80")
    diagnosis_display = c4.text_input("Diagnosis", placeholder="e.g., Acute appendicitis")
    cpt_code = c3.text_input("CPT Procedure Code", placeholder="e.g., 44970")
    procedure_display = c4.text_input("Procedure", placeholder="e.g., Laparoscopic appendectomy")
    actual_or_minutes = c3.number_input("Actual OR Duration (mins)", min_value=0, max_value=1440, value=75)
    or_turnover_minutes = c4.number_input("OR Turnover Time (mins)", min_value=0, max_value=480, value=25)

    st.subheader("3. Billing & Workforce")
    c5, c6 = st.columns(2)
    claim_id = c5.text_input("Claim ID", placeholder="e.g., CLM-883920")
    payer = c6.selectbox("Payer", ["Medicare", "Medicaid", "BlueCross", "Aetna", "UnitedHealth", "Self-Pay"])
    submitted_charge_usd = c5.number_input("Submitted Charge (USD)", min_value=0.0, value=12500.0, step=100.0)
    claim_denial_flag = c6.selectbox("Claim Denied?", ["0", "1"], format_func=lambda x: "No" if x == "0" else "Yes")
    nurse_emp_id = c5.text_input("Assigned Nurse ID", placeholder="e.g., N-402")
    overtime_hours = c6.number_input("Nurse Overtime Hours", min_value=0.0, max_value=40.0, value=1.5, step=0.5)

    submitted = st.form_submit_button("Submit Clean Record", type="primary")

if submitted:
    if not patient_id.strip():
        st.error("Patient ID is required.")
    else:
        encounter_id = str(uuid.uuid4())
        candidate_row = {
            "encounter_id": encounter_id,
            "patient_id": patient_id.strip(),
            "age": str(age),
            "sex": sex,
            "unit_assigned": unit_assigned,
            "admit_timestamp": datetime.combine(admit_date, admit_time).strftime("%Y-%m-%dT%H:%M:%S"),
            "bed_occupancy_pct": str(bed_occupancy_pct),
            "icd10_code": icd10_code.strip() or None,
            "diagnosis_display": diagnosis_display.strip() or None,
            "cpt_code": cpt_code.strip() or None,
            "procedure_display": procedure_display.strip() or None,
            "actual_or_minutes": str(actual_or_minutes),
            "or_turnover_minutes": str(or_turnover_minutes),
            "claim_id": claim_id.strip() or None,
            "payer": payer,
            "submitted_charge_usd": str(submitted_charge_usd),
            "claim_denial_flag": claim_denial_flag,
            "nurse_emp_id": nurse_emp_id.strip() or None,
            "overtime_hours": str(overtime_hours),
        }
        filtered = {k: v for k, v in candidate_row.items() if k in valid_cols}
        cols_sql = ", ".join(f'"{k}"' for k in filtered)
        vals_sql = ", ".join(f":{k}" for k in filtered)

        with engine.begin() as conn:
            new_id = conn.execute(
                text(f"INSERT INTO source.surgical_encounters_raw ({cols_sql}) VALUES ({vals_sql}) RETURNING source_id;"),
                filtered,
            ).scalar_one()

        st.success(f"Saved encounter `{encounter_id}` (Queue ID #{new_id:,}). It will ingest on the next monthly pipeline run.")
