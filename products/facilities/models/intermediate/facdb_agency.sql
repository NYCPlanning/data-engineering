with agencies as (
    select
        managing_agency_acronym as agencyabbrev,
        managing_agency as overagency,
        overlevel,
        optype
    from {{ source('facdb', 'dcp_managing_agencies_lookup') }}
    where operates_facilities::boolean
)

select
    base.uid,
    base.opname,
    base.opabbrev,
    op.optype,
    base.overabbrev,
    ov.overagency,
    ov.overlevel
from {{ source('facdb', 'facdb_base') }} as base
left join agencies as op
    on base.opabbrev = op.agencyabbrev
left join agencies as ov
    on base.overabbrev = ov.agencyabbrev
