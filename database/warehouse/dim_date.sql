-- Adds every calendar date found in the new staging rows that is not yet in dim_date.
WITH new_rows AS (
    SELECT *
    FROM staging.stg_healthcare_records s
    WHERE s.staging_id > :from_id AND s.staging_id <= :to_id
      AND s.dq_status <> 'rejected'
),
src_dates AS (
    SELECT DISTINCT d
    FROM new_rows n
    CROSS JOIN LATERAL (VALUES
        (n.triage_timestamp::date),
        (n.physician_assessment_timestamp::date),
        (n.admit_timestamp::date),
        (n.discharge_timestamp::date),
        (n.or_start::date),
        (n.or_end::date),
        (n.appointment_request_date),
        (n.kit_expiration_date)
    ) AS x (d)
    WHERE d IS NOT NULL
)
INSERT INTO warehouse.dim_date (
    date_key, full_date, year, quarter, month, month_name,
    day, day_of_week, day_name, week_of_year, is_weekend
)
SELECT
    to_char(sd.d, 'YYYYMMDD')::int,
    sd.d,
    EXTRACT(YEAR    FROM sd.d)::smallint,
    EXTRACT(QUARTER FROM sd.d)::smallint,
    EXTRACT(MONTH   FROM sd.d)::smallint,
    TRIM(to_char(sd.d, 'Month')),
    EXTRACT(DAY     FROM sd.d)::smallint,
    EXTRACT(ISODOW  FROM sd.d)::smallint,
    TRIM(to_char(sd.d, 'Day')),
    EXTRACT(WEEK    FROM sd.d)::smallint,
    EXTRACT(ISODOW  FROM sd.d) IN (6, 7)
FROM src_dates sd
ON CONFLICT (date_key) DO NOTHING;
