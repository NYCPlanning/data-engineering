"""`python -m dcpy.services ...`: services' own CLI, with base registrations only. DCP's CLI mounts
it as `python -m dcpy.gde services ...` after dcpy.gde.setup(); use that for commands that read
DCP's stores."""

from dcpy.services._cli import app

if __name__ == "__main__":
    app()
