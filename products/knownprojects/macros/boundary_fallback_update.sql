{#
    Assign projects that matched no boundary to the one their geometry overlaps
    most.

    Carried over from the source scripts' closing UPDATE, which took whichever
    intersecting boundary came first. A waterfront lot whose centroid falls in
    the water can touch two boroughs' boundaries, so that pick could differ
    between geographies and between builds. Largest overlap, then boundary id,
    makes it the same every time.

    Rescued projects are whole projects in a single geography, so every measure
    takes the full value.
#}

{% macro boundary_fallback_update(boundary_table, id_column, suffix) %}
    UPDATE {{ this }} AS a
    SET
        {{ suffix }} = f.boundary_id,
        proportion_in_{{ suffix }} = 1,
        units_net_in_{{ suffix }} = a.units_net,
        future_phased_units_total_in_{{ suffix }} = a.future_phased_units_total,
        future_units_without_phasing_in_{{ suffix }} = a.future_units_without_phasing,
        completed_units_in_{{ suffix }} = a.completed_units,
        within_5_years_in_{{ suffix }} = a.within_5_years,
        from_5_to_10_years_in_{{ suffix }} = a.from_5_to_10_years,
        after_10_years_in_{{ suffix }} = a.after_10_years,
        uncertain_timing_in_{{ suffix }} = a.uncertain_timing
    FROM (
        SELECT DISTINCT ON (t.source, t.record_id)
            t.source,
            t.record_id,
            b.{{ id_column }} AS boundary_id
        FROM {{ this }} AS t
        INNER JOIN {{ source('recipe_sources', boundary_table) }} AS b
            ON st_intersects(t.geometry, b.geometry)
        WHERE
            t.{{ suffix }} IS NULL
            AND NOT st_isempty(t.geometry)
        ORDER BY
            t.source,
            t.record_id,
            st_area(st_intersection(t.geometry, b.geometry)) DESC,
            b.{{ id_column }}
    ) AS f
    WHERE
        a.{{ suffix }} IS NULL
        AND a.source = f.source
        AND a.record_id = f.record_id
{% endmacro %}
