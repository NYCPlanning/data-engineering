"""`python -m dcpy.services.migrations ...`, the same commands as `python -m dcpy.services
migrations ...` without loading the rest of the services CLI."""

from dcpy.services.migrations._cli import app

if __name__ == "__main__":
    app()
