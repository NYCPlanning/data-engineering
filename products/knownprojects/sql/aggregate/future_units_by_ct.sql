{{ config(tags=['aggregate_general']) }}

WITH project_records AS (
    SELECT * FROM {{ ref('longform_ct_output') }}
),

ct_details AS (
    SELECT * FROM {{ source('recipe_sources', 'dcp_ct2020') }}
),

project_records_with_ct_details AS (
    SELECT
        project_records.*,
        ct_details.geometry AS ct_geometry
    FROM project_records
    LEFT JOIN
        ct_details ON
        project_records.ct = ct_details.boroct2020
),

future_units_with_ct AS (
    SELECT
        ct,
        record_id,
        units_gross,
        units_net,
        units_net_in_ct,
        future_phased_units_total_in_ct,
        future_units_without_phasing_in_ct,
        completed_units_in_ct,
        coalesce(within_5_years_in_ct, 0) AS within_5_years_in_ct,
        coalesce(from_5_to_10_years_in_ct, 0) AS from_5_to_10_years_in_ct,
        coalesce(after_10_years_in_ct, 0) AS after_10_years_in_ct,
        coalesce(uncertain_timing_in_ct, 0) AS uncertain_timing_in_ct,
        ct_geometry
    FROM project_records_with_ct_details
    WHERE units_net != 0
),

future_units_by_ct AS (
    SELECT
        ct,
        count(record_id) AS records_in_ct,
        sum(units_gross) AS units_gross,
        sum(units_net_in_ct) AS units_net,
        sum(future_phased_units_total_in_ct) AS future_phased_units_total,
        sum(future_units_without_phasing_in_ct) AS future_units_without_phasing,
        sum(completed_units_in_ct) AS completed_units,
        sum(within_5_years_in_ct) AS within_5_years,
        sum(from_5_to_10_years_in_ct) AS from_5_to_10_years,
        sum(after_10_years_in_ct) AS after_10_years,
        sum(uncertain_timing_in_ct) AS uncertain_timing,
        ct_geometry
    FROM future_units_with_ct
    GROUP BY ct, ct_geometry
)

SELECT * FROM future_units_by_ct
