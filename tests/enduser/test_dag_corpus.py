"""Exercise end-user DagBag and collection workflows."""

from pathlib import Path

import pytest

pytestmark = pytest.mark.compat

CORPUS = Path(__file__).parents[1] / "dags"


def test_dagbag_imports_the_artifact_corpus(pytester: pytest.Pytester) -> None:
    """Parse every valid corpus Dag and retain the intentional import error."""

    pytester.makepyfile(
        """
        def test_imports(dag_bag):
            expected = {
                "asset_consumer", "asset_outlet", "chained", "happy_path", "mapped",
                "provider_composition", "sensor",
            }
            assert set(dag_bag.dags) == expected
            assert len(dag_bag.import_errors) == 1
            assert next(iter(dag_bag.import_errors)).endswith("broken.py")
        """
    )

    result = pytester.runpytest_subprocess("-q", f"--dag-folder={CORPUS}")

    result.assert_outcomes(passed=1)
