"""load_engine: curves into Postgres: template's curved input (products/template's checked-in
file geodatabase) as a linear table plus its arcs, and exports.tables writing both back out."""

import shutil
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from dcpy.connectors.ingest_datastore import DatasetType
from dcpy.lifecycle import data_loader
from dcpy.lifecycle.builds import tables
from dcpy.lifecycle.builds.models import ExportTable, InputDataset

GDB_ZIP = (
    Path(__file__).resolve().parents[3]
    / "products/template/tests/test_data/curves/template_curves.gdb.zip"
)
# {layer: (features, arcs)}, as make_template_curves_gdb.sh writes them
LAYERS = {"curve_lines": (4, 4), "curve_polygons": (3, 3)}


@pytest.fixture
def pg(clean_build_engine):
    """clean_build_engine drops the schema; the loader needs it to exist."""
    clean_build_engine.create_schema()
    return clean_build_engine


@pytest.mark.parametrize("layer", LAYERS)
def test_curves_load_into_postgres_and_export(pg, tmp_path, layer):
    shutil.copy(GDB_ZIP, tmp_path / GDB_ZIP.name)  # unzipped beside it
    table = f"template_{layer}"
    ds = InputDataset(
        id="template_curves",
        import_as=table,
        file_type=DatasetType.geodatabase,
        version="v1",
        load_engine="curves",
        custom={"filename": GDB_ZIP.name, "layer_name": layer},
    )
    data_loader.load_dataset_into_pg(ds, pg, tmp_path)

    features, arcs = LAYERS[layer]
    rows = pg.execute_select_query(
        f'SELECT ogc_fid, ST_SRID(geom) AS srid FROM "{pg.schema}"."{table}" ORDER BY 1'
    )
    assert list(rows["ogc_fid"]) == list(range(1, features + 1))
    assert set(rows["srid"]) == {2263}
    arc_fids = pg.execute_select_query(
        f'SELECT ogc_fid FROM "{pg.schema}"."{table}_arcs"'
    )["ogc_fid"]
    assert len(arc_fids) == arcs and set(arc_fids) <= set(rows["ogc_fid"])

    # exports.tables finds the arcs by the _arcs suffix
    out = tmp_path / "build"
    tables.export_table(ExportTable(table=table), out, pg)
    assert pq.read_metadata(tables.parquet_path(out, table)).num_rows == features
    assert pq.read_metadata(tables.arcs_path(out, table)).num_rows == arcs
