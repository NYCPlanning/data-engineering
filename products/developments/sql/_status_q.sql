/*
DESCRIPTION:
    This script is created to assign/recode the field "date_permittd"

INPUTS:
    INIT_devdb (
        job_number
    )

    dob_bis_permits (
        job__,
        job_doc___,
        job_type,
        issuance_date
    )

    dob_now_permits (
        job_filing_number,
        issued_date
    )

    dob_now_approved_permits (
        job_filing_number,
        issued_date
    )

OUTPUTS:
    STATUS_Q_devdb (
        job_number text,
        date_permittd date,
        permit_year text,
        permit_qrtr text
    )

*/
DROP TABLE IF EXISTS status_q_devdb;
WITH
-- dob_bis_permits is ingested raw; alias Socrata's API field names to
-- the names this script expects
permits AS (
    SELECT
        job__ AS jobnum,
        job_doc___ AS jobdocnum,
        job_type AS jobtype,
        issuance_date AS issuancedate
    FROM dob_bis_permits
),
-- neither source has every permit, so a job's first permit can be in either one
now_permits AS (
    SELECT
        job_filing_number,
        issued_date::date AS issued_date
    FROM dob_now_approved_permits
    UNION ALL
    SELECT
        job_filing_number,
        issued_date::date AS issued_date
    FROM dob_now_permits
),
status_q_create AS (
    SELECT
        jobnum AS job_number,
        min(issuancedate::date) AS date_permittd
    FROM permits
    WHERE
        jobdocnum = '01'
        AND jobtype ~* 'A1|DM|NB|A2'
    GROUP BY jobnum
    UNION
    SELECT
        left(job_filing_number, strpos(job_filing_number, '-') - 1)::text AS job_number,
        min(issued_date) AS date_permittd
    FROM now_permits
    GROUP BY left(job_filing_number, strpos(job_filing_number, '-') - 1)::text
)
SELECT
    job_number,
    date_permittd,
    extract(YEAR FROM date_permittd)::text AS permit_year,
    year_quarter(date_permittd) AS permit_qrtr
INTO status_q_devdb
FROM status_q_create
