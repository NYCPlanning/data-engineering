import os
from pathlib import Path

APP_PATH = Path(__file__).parent.parent
ROOT_PATH = APP_PATH.parent.parent

# The QA database on BUILD_ENGINE_SERVER (source reports). `qaqc` unless QAQC_DB says otherwise;
# DigitalOcean's was edm-qaqc, and Azure has no edm-* names.
QAQC_DB = os.environ.get("QAQC_DB") or "qaqc"
QAQC_DB_SCHEMA_SOURCE_DATA = "source_data"
