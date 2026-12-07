"""DCP's ingest groups (`ingest_groups:` in gde.yml) name real templates, and a scheduled group's
templates don't need a version."""

from dcpy.gde import config as gde_config
from dcpy.lifecycle import connectivity, dataset_versions
from dcpy.lifecycle.ingest import groups
from dcpy.lifecycle.launch import choices


def test_groups_name_existing_templates():
    found = groups.load_groups([gde_config.CONNECTORS])
    assert {"open_data", "arcgis_feature_server", "bytes_quarterly"} <= set(found)
    templates = dataset_versions.template_datasets()
    missing = {
        g.name: [t for t in g.templates if t not in templates] for g in found.values()
    }
    assert all(not m for m in missing.values()), missing


def test_scheduled_groups_dont_need_a_version():
    template_dir = connectivity.template_directory()
    for group in groups.load_groups([gde_config.CONNECTORS]).values():
        if group.cron:
            needing = [
                t
                for t in group.templates
                if choices.template_takes_version(t, template_dir)
            ]
            assert not needing, f"{group.name}: {needing} need a version"
