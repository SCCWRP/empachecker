# Columns whose lookup list is enforced by a custom check instead of a
# foreign key. The schema page only finds lookups through foreign keys, so
# these would otherwise show no lookup list. When a custom check starts
# holding a column to a lookup list, add the column here.
#
# {table: {column: (lookup table, note appended to the description)}}

MULTI_PLANT = 'Each name must match lu_plantspecies.'

CUSTOM_LOOKUPS = {
    'tbl_fish_sample_metadata': {
        'station_sav_scientificname': ('lu_plantspecies', MULTI_PLANT),
        'station_algae_scientificname': ('lu_plantspecies', MULTI_PLANT),
        'net_sav_scientificname': ('lu_plantspecies', MULTI_PLANT),
        'net_algae_scientificname': ('lu_plantspecies', MULTI_PLANT),
    },
    'tbl_sedchem_data': {
        'analytename': (
            'lu_sedchemanalytes',
            'Must match lu_sedchemanalytes, and fractionname and units must be one of that analyte\'s allowed pairs.'
        ),
    },
}


def apply_custom_lookups(df, table):
    """Fill lookuplist_table_name and extend description for custom-checked columns."""
    for col, (lookup, note) in CUSTOM_LOOKUPS.get(table, {}).items():
        mask = df['column_name'] == col
        if not mask.any():
            continue
        df.loc[mask, 'lookuplist_table_name'] = lookup
        df.loc[mask, 'description'] = df.loc[mask, 'description'].apply(lambda d: _add_note(d, note))
    return df


def _add_note(description, note):
    description = description.strip() if isinstance(description, str) else ''
    if note in description:
        return description
    if description and description[-1] not in '.)!?':
        description += '.'
    return f"{description} {note}".strip()
