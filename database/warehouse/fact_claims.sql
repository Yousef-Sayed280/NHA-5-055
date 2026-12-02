-- One row per claim; the latest staging row of a claim wins.
-- Every non-rejected staging row has an encounter_id, and fact_encounters
-- is loaded first from the same rows, so the JOIN never drops a claim.
WITH c AS (
    SELECT DISTINCT ON (s.claim_id) s.*
    FROM staging.stg_healthcare_records s
    WHERE s.staging_id > :from_id AND s.staging_id <= :to_id
      AND s.dq_status <> 'rejected'
      AND s.claim_id IS NOT NULL
    ORDER BY s.claim_id, s.staging_id DESC
)
INSERT INTO warehouse.fact_claims (
    claim_id, encounter_id, payer_key, npi_billing, drg_weight,
    submitted_charge_usd, allowed_amount_usd, patient_responsibility_usd,
    fraud_upcoding_flag, fraud_duplicate_flag, fraud_unbundling_flag,
    claim_denial_flag, denial_reason_code
)
SELECT
    c.claim_id, c.encounter_id, py.payer_key, c.npi_billing, c.drg_weight,
    c.submitted_charge_usd, c.allowed_amount_usd, c.patient_responsibility_usd,
    c.fraud_upcoding_flag, c.fraud_duplicate_flag, c.fraud_unbundling_flag,
    c.claim_denial_flag, c.denial_reason_code
FROM c
JOIN warehouse.fact_encounters e  ON e.encounter_id = c.encounter_id
LEFT JOIN warehouse.dim_payer py  ON py.payer_name  = c.payer
ON CONFLICT (claim_id) DO UPDATE SET
    encounter_id               = EXCLUDED.encounter_id,
    payer_key                  = EXCLUDED.payer_key,
    npi_billing                = EXCLUDED.npi_billing,
    drg_weight                 = EXCLUDED.drg_weight,
    submitted_charge_usd       = EXCLUDED.submitted_charge_usd,
    allowed_amount_usd         = EXCLUDED.allowed_amount_usd,
    patient_responsibility_usd = EXCLUDED.patient_responsibility_usd,
    fraud_upcoding_flag        = EXCLUDED.fraud_upcoding_flag,
    fraud_duplicate_flag       = EXCLUDED.fraud_duplicate_flag,
    fraud_unbundling_flag      = EXCLUDED.fraud_unbundling_flag,
    claim_denial_flag          = EXCLUDED.claim_denial_flag,
    denial_reason_code         = EXCLUDED.denial_reason_code;
