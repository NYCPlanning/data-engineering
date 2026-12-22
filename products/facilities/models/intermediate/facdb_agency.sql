with agencies as (
    select
        managing_agency_acronym as agencyabbrev,
        managing_agency as overagency,
        overlevel,
        optype
    from {{ source('facdb', 'dcp_managing_agencies_lookup') }}
    where operates_facilities::boolean
),

base as (
    select * from {{ source('facdb', 'facdb_base') }}
),

-- Spellings of one operator share a key: case, punctuation, spacing and a
-- trailing legal suffix (Inc, LLC, ...) don't count
operator_spellings as (
    select
        opname,
        regexp_replace(
            regexp_replace(
                upper(opname),
                '[\s,.]+(INC|INCORPORATED|LLC|CORP|CORPORATION|LTD)\.?\s*$', ''
            ),
            '[^A-Z0-9]', '', 'g'
        ) as opname_key,
        count(*) as records
    from base
    where nullif(trim(opname), '') is not null
    group by opname
),

-- Prefer spellings with lowercase letters and spaces, without INITCAP's
-- capital after an apostrophe (Children'S), then the most common one
preferred_spellings as (
    select distinct on (opname_key)
        opname_key,
        regexp_replace(trim(opname), '\s+', ' ', 'g') as opname
    from operator_spellings
    order by
        opname_key,
        opname !~ '[a-z]',
        opname !~ ' ',
        opname ~ '[a-z]''[A-Z]',
        records desc,
        opname
),

standardized_operators as (
    select
        operator_spellings.opname as source_opname,
        regexp_replace(preferred_spellings.opname, '([a-z])''S\M', '\1''s', 'g') as opname
    from operator_spellings
    inner join preferred_spellings
        on operator_spellings.opname_key = preferred_spellings.opname_key
    where operator_spellings.opname_key != ''
)

select
    base.uid,
    coalesce(standardized_operators.opname, base.opname) as opname,
    base.opabbrev,
    op.optype,
    op.overlevel as oplevel,
    base.overabbrev,
    ov.overagency,
    ov.overlevel
from base
left join standardized_operators
    on base.opname = standardized_operators.source_opname
left join agencies as op
    on base.opabbrev = op.agencyabbrev
left join agencies as ov
    on base.overabbrev = ov.agencyabbrev
