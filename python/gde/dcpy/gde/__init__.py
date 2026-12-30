"""dcpy-gde: the house package. DCP/GDE-specific code and config that isn't library code.

`setup()` configures a process for DCP: entry points (the gde CLI, Dagster definitions, de-tools,
scripts) call it before using lifecycle."""


def setup() -> None:
    """Register DCP's connectors, version schemes, ingest groups and run backend
    (dcpy.gde.registrations), then run DCPY_SETUP_EXTRA's function, if set. Idempotent: later
    calls do nothing."""
    from dcpy.gde import registrations
    from dcpy.lifecycle import setup as lifecycle_setup

    lifecycle_setup.run(registrations.ORIGIN, registrations.register)
    lifecycle_setup.run_extra()
