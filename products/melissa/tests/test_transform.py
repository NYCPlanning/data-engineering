import pytest
import transform


@pytest.mark.parametrize(
    "config, expected",
    [
        (None, None),
        ("{}", None),
        ('{"row_limit": 0}', None),
        ('{"row_limit": 500}', 500),
    ],
)
def test_row_limit(config, expected):
    assert transform.row_limit(config) == expected
