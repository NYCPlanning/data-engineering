import os

import pytest
from hypothesis import settings

# Must be set before dcpy.configuration is imported anywhere in this test run: it
# otherwise defaults BUILD_ENGINE_SCHEMA to the sanitized git branch name.
os.environ["RECIPES_BUCKET"] = "test-recipes"
os.environ["PUBLISHING_BUCKET"] = "test-publishing"
os.environ["BUILD_ENGINE_SCHEMA"] = "unit_tests"
# Extra hosts moto answers for (test_do_recipes_input: Azure and DigitalOcean side by side).
# Must be set before moto is imported.
os.environ["MOTO_S3_CUSTOM_ENDPOINTS"] = "https://az.test,https://do.test"

# DCP's registrations only, whatever the shell has: tests look connectors up by name.
os.environ.pop("DCPY_SETUP", None)
os.environ.pop("DCPY_SETUP_EXTRA", None)

# Generated (hypothesis) tests: modest example counts so the suite stays fast, and no deadline,
# so a slow first example (imports, a cold cache) isn't a failure. HYPOTHESIS_PROFILE=thorough
# searches harder.
settings.register_profile("dcpy", max_examples=50, deadline=None)
settings.register_profile("thorough", max_examples=2000, deadline=None)
settings.load_profile(os.environ.get("HYPOTHESIS_PROFILE", "dcpy"))

import dcpy.gde  # noqa: E402

dcpy.gde.setup()


@pytest.fixture(scope="session", autouse=True)
def ensure_no_callouts():
    import socket

    # botocore lazily imports urllib3.contrib.socks (-> PySocks) the first time a boto3
    # client is constructed; pre-import it while socket.socket is still the real class.
    # See python/lifecycle/test/conftest.py.
    try:
        import socks  # noqa: F401
    except ImportError:
        pass

    def guard(*args, **kwargs):
        raise Exception("No internet allowed in the unit tests!")

    socket.socket = guard
