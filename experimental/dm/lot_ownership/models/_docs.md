{% docs lot_caveats %}
PTS owner names, NYS entities, and HPD registrations cover the whole city. ACRIS deeds are only read for the
Bronx, so the deed columns and grantee address links are null or missing elsewhere. Geometry is EPSG:4326.
{% enddocs %}

{% docs bbl %}The lot's borough, block, and lot number, as 10 digits of text.{% enddocs %}
{% docs borough_block %}The first six digits of the BBL. A tax block isn't always one physical block.{% enddocs %}
{% docs borough %}The borough code PLUTO uses: MN, BX, BK, QN, or SI.{% enddocs %}
{% docs owner_name %}The owner name in PTS, as PLUTO has it.{% enddocs %}
{% docs owner_type %}PLUTO's owner type. C, M, and O are public ownership from COLP. X means fully tax exempt.{% enddocs %}
{% docs has_public_ownership %}PLUTO's owner type is C, M, or O. One of the five owner kind flags, which exactly one of is true.{% enddocs %}
{% docs is_owned_by_an_entity %}The owner name has an entity suffix, looks like an organization, or matches a NYS entity.{% enddocs %}
{% docs is_owned_by_a_trust %}The owner name has TRUST in it and isn't an entity.{% enddocs %}
{% docs is_owned_by_an_individual %}The owner name isn't public, an entity, or a trust, so it's taken to be a person's.{% enddocs %}
{% docs has_no_owner_name %}PTS has no owner name, or a placeholder like UNAVAILABLE OWNER.{% enddocs %}
{% docs is_fully_tax_exempt %}PLUTO's owner type is X. Includes private institutions, so it isn't an owner kind.{% enddocs %}
{% docs is_condo_billing_lot %}A condo's billing lot. Its owner name is a placeholder, sponsor, or board, not the unit owners.{% enddocs %}
{% docs has_one_nys_entity %}The owner name matches exactly one NYS entity, so the lot has a DOS ID.{% enddocs %}
{% docs has_several_nys_entities %}The owner name matches more than one NYS entity, so no DOS ID is kept.{% enddocs %}
{% docs nys_match_method %}`exact`, or `without suffix` for names like "245 PD REALTY" matched to "245 PD REALTY LLC". Null without one match.{% enddocs %}
{% docs nys_entity_name %}The matched NYS entity's current name. Null without exactly one match.{% enddocs %}
{% docs dos_id %}The matched NYS entity's DOS ID. Null without exactly one match.{% enddocs %}
{% docs process_address_nys_entities %}How many NYS entities share the matched entity's process address. Registered agent services have tens of thousands.{% enddocs %}
{% docs has_hpd_registration %}HPD has a multiple dwelling registration for the lot.{% enddocs %}
{% docs has_acris_coverage %}ACRIS deeds were read for the lot's borough. When false, the deed columns are null for that reason.{% enddocs %}
{% docs latest_deed_date %}The date of the lot's latest deed, from its document date or else its recorded date. Null with no deed of the types read.{% enddocs %}
{% docs latest_deed_grantees %}How many grantees the deeds on the latest deed date name.{% enddocs %}
{% docs is_pts_owner_a_latest_grantee %}Whether PTS's owner is one of those grantees. Null when there's no deed to compare.{% enddocs %}
{% docs linked_lots %}How many other lots share a link with this one. Person names link citywide, so this is noisy for individuals.{% enddocs %}
{% docs linked_lots_on_block %}The same, counting only lots on this lot's tax block.{% enddocs %}
{% docs is_linked_by_owner_name %}Linked to another lot through a DOS ID or the same normalized owner name, which PLUTO already shows.{% enddocs %}
{% docs is_linked_by_owner_name_on_block %}The same, to a lot on this lot's tax block.{% enddocs %}
{% docs is_linked_by_address %}Linked to another lot through a grantee or NYS process address, which PLUTO doesn't show.{% enddocs %}
{% docs is_linked_by_address_on_block %}The same, to a lot on this lot's tax block.{% enddocs %}
{% docs link_group_id %}The lot's link group, `group-` and the group's lowest BBL, like `group-3066870081`. A group is every lot chained to this one through pairs that share a DOS ID or entity name, or a person name or address on the same tax block. Public lots aren't chained. A lot with no such pairs is a group of one. The ID changes when the group's lowest BBL changes, so key notes on BBLs, not on this.{% enddocs %}

{% docs link_group_name %}The most common PTS owner name in the lot's link group, with ties going to the lowest BBL. Null when no lot in the group has an owner name. A label, not a key.{% enddocs %}

{% docs link_group_lots %}How many lots are in the lot's link group, including this one.{% enddocs %}

{% docs lot_group %}One summary group per lot, A to G, checked in that order. Groups E and F are the least reliable.{% enddocs %}
{% docs pair_geom %}A straight line between a point inside each lot, in EPSG:4326. Null when either lot has no MapPLUTO polygon.{% enddocs %}

{% docs geom %}The lot's polygon from MapPLUTO, clipped to the shoreline, in EPSG:4326. Null for the few lots MapPLUTO has no polygon for.{% enddocs %}

{% docs bbl_a %}The lower BBL of the pair.{% enddocs %}
{% docs bbl_b %}The higher BBL of the pair.{% enddocs %}

{% docs link_id %}The pair's ID, `bbl_a-bbl_b`, like `3066870081-5016730072`. The same pair gets the same ID in every build.{% enddocs %}

{% docs link_kinds %}The kinds of link the pair shares, joined by `+` in a fixed order: `dos_id`, `entity_name`, `person_name`, `grantee_address`, `process_address`. Like `dos_id+grantee_address`. The same as the `shares_` columns, in one field.{% enddocs %}
{% docs is_same_block %}Both lots are on one tax block. Common ownership can span blocks, and neighbors can share a name by chance.{% enddocs %}
{% docs shares_dos_id %}Both owner names match the same NYS entity.{% enddocs %}
{% docs shares_entity_name %}Both lots are owned by an entity or trust without a DOS ID, with the same name once normalized and without its suffix.{% enddocs %}
{% docs shares_person_name %}Both lots are owned by an individual with the same normalized name. Weak off the tax block: different people share common names.{% enddocs %}
{% docs shares_grantee_address %}A grantee on each lot's latest deeds has the same house number and street. Addresses with more than 10 owner names or a government grantee don't count, and neither do individuals unless another owner there shares a name word. Bronx only.{% enddocs %}
{% docs shares_process_address %}Each lot's owning entity, or the lot's own address, is at the same NYS process address, with 10 or fewer owner names there.{% enddocs %}
{% docs shared_dos_id %}The DOS ID they share, if any.{% enddocs %}
{% docs shared_grantee_address %}The normalized grantee address and borough they share, if any. The lowest when there are several.{% enddocs %}
{% docs shared_process_address %}The normalized process address and borough they share, if any. The lowest when there are several.{% enddocs %}
