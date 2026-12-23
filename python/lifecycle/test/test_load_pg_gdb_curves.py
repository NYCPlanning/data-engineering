"""load_engine: curves into Postgres (template's curved input): a linear table plus its
arcs, from products/template's checked-in file geodatabase. The client is mocked; the
real load runs in apps/dcpy_integration_tests and the stack's template build."""

import shutil
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from dcpy.connectors.ingest_datastore import DatasetType
from dcpy.lifecycle import data_loader
from dcpy.lifecycle.builds.models import InputDataset

GDB_ZIP = (
    Path(__file__).resolve().parents[3]
    / "products/template/tests/test_data/curves/template_curves.gdb.zip"
)


def _ds(**custom) -> InputDataset:
    return InputDataset(
        id="template_curves",
        import_as="template_curve_lines",
        file_type=DatasetType.geodatabase,
        version="v1",
        load_engine="curves",
        custom={"filename": GDB_ZIP.name, "layer_name": "curve_lines", **custom},
    )


@pytest.fixture
def gdb_dir(tmp_path) -> Path:
    """The pulled version folder: the zip is unzipped beside it, so not in the repo."""
    shutil.copy(GDB_ZIP, tmp_path / GDB_ZIP.name)
    return tmp_path


def test_curves_into_pg_loads_linear_and_arcs(gdb_dir):
    pg = MagicMock()
    pg.schema = "build"
    table = data_loader.load_dataset_into_pg(_ds(), pg, gdb_dir)
    assert table == "build.template_curve_lines"

    (linear, name), (arcs, arcs_name) = [
        c.args for c in pg.insert_dataframe.call_args_list
    ]
    assert (name, arcs_name) == ("template_curve_lines", "template_curve_lines_arcs")
    # the curve library's ogc_fid kept, geometry as geom, lowercase names, as ogr2ogr loads
    assert list(linear.columns) == ["ogc_fid", "id", "name", "geom"]
    assert linear.geometry.name == "geom" and linear.crs.to_epsg() == 2263
    assert list(linear["ogc_fid"]) == [1, 2, 3, 4]
    assert set(linear.geom_type) == {"MultiLineString"}
    # 4 arcs, keyed to their features' ogc_fid (the straight line has none)
    assert len(arcs) == 4
    assert sorted(set(arcs["ogc_fid"])) == [1, 2, 3]
    assert {"x0", "y0", "x1", "y1", "x2", "y2"} <= set(arcs.columns)

    [pk] = [c.args[0] for c in pg.execute_query.call_args_list]
    assert pk == 'ALTER TABLE "build"."template_curve_lines" ADD PRIMARY KEY (ogc_fid)'
    # the version column on the linear table only
    pg.add_table_column.assert_called_once()
    assert pg.add_table_column.call_args.args[0] == "template_curve_lines"
    pg.add_pk.assert_not_called()


def test_curves_into_pg_needs_a_layer(gdb_dir):
    ds = _ds()
    ds.custom.pop("layer_name")
    with pytest.raises(Exception, match="layer_name"):
        data_loader.load_dataset_into_pg(ds, MagicMock(), gdb_dir)
