#!/bin/bash
# The build itself runs from recipe.yml (build_scripts/transform.py):
#   uv run python3 -m dcpy lifecycle builds build run --recipe-path recipe.lock.yml
case $1 in
    export ) ./bash/04_export.sh ;;
    upload ) python3 -m dcpy.lifecycle.stores.publishing upload -p db-colp -a "$(python3 -m dcpy lifecycle builds build acl db-colp)" ;;
    * ) echo "COMMAND \"$1\" is not found. (valid commands: export|upload)" ;;
esac
