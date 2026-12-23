"""Unpack the packaged flat files (package/flat_files/dataset_files/flat_files.zip) into
the dev files dir (paths.dataset_files_dir, QA_DIR/dev_files), where validate_outputs.sh
diffs them line by line against prod's. QA reads the files as they ship.

Run as the QA stage (dcpy lifecycle builds qa run), from products/cscl.
"""

import shutil
import zipfile

from paths import dataset_files_dir, flat_files_zip

from dcpy.utils.logging import logger


def main() -> None:
    source = flat_files_zip()
    target = dataset_files_dir()
    if target.exists():
        shutil.rmtree(target)
    target.mkdir(parents=True)
    with zipfile.ZipFile(source) as zf:
        zf.extractall(target)
        logger.info(
            f"Unpacked {len(zf.namelist())} flat files from {source} to {target}"
        )


if __name__ == "__main__":
    main()
