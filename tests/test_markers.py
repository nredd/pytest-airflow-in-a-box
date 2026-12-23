"""Test strict marker registration and typed argument access."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest

from pytest_airflow_in_a_box import markers
from pytest_airflow_in_a_box._compat.capabilities import AirflowFamily
from pytest_airflow_in_a_box.markers import read_bool_marker


class _MarkedNode:
    """Provide a minimal typed marker lookup for direct tests."""

    def __init__(self, marker: pytest.Mark | None) -> None:
        """Store the marker returned by every lookup.

        Parameters:
            marker: pytest.Mark | None returned by ``get_closest_marker``.
        """

        self.marker = marker

    def get_closest_marker(self, name: str) -> pytest.Mark | None:
        """Return the stored marker after validating the requested name.

        Parameters:
            name: str containing the expected marker name.

        Returns:
            pytest.Mark | None containing the stored marker.
        """

        assert name == "need_serialized_dag"
        return self.marker


@pytest.mark.parametrize(
    ("marker", "default", "expected"),
    [
        (None, False, False),
        (None, True, True),
        (pytest.mark.need_serialized_dag.mark, False, True),
        (pytest.mark.need_serialized_dag(True).mark, False, True),
        (pytest.mark.need_serialized_dag(False).mark, True, False),
    ],
)
def test_read_bool_marker(marker: pytest.Mark | None, *, default: bool, expected: bool) -> None:
    """Read absent, bare, true, and false marker forms without coercion."""

    assert (
        read_bool_marker(_MarkedNode(marker), "need_serialized_dag", default=default) is expected
    )


@pytest.mark.parametrize(
    ("marker", "message"),
    [
        (
            pytest.mark.need_serialized_dag(enabled=True).mark,
            "does not accept keyword arguments",
        ),
        (
            pytest.mark.need_serialized_dag(True, False).mark,
            "accepts at most one boolean argument",
        ),
        (
            pytest.mark.need_serialized_dag(1).mark,
            "argument must be a boolean: '1'",
        ),
    ],
)
def test_read_bool_marker_rejects_invalid_arguments(marker: pytest.Mark, message: str) -> None:
    """Reject every marker form outside the documented boolean contract."""

    with pytest.raises(pytest.UsageError, match=message):
        read_bool_marker(_MarkedNode(marker), "need_serialized_dag", default=False)


def test_read_bool_marker_rejects_empty_name() -> None:
    """Require a usable marker name before consulting a node."""

    with pytest.raises(ValueError, match="non-empty marker name"):
        read_bool_marker(_MarkedNode(None), "", default=False)


def test_registered_markers_pass_strict_validation(pytester: pytest.Pytester) -> None:
    """Register every public marker before strict collection validation."""

    pytester.makeconftest(
        """
        import pytest

        @pytest.fixture(scope="session")
        def api_server_url():
            return "http://127.0.0.1:9"
        """
    )
    pytester.makepyfile(
        """
        import pytest

        @pytest.mark.api_test
        @pytest.mark.compat
        @pytest.mark.db_test
        @pytest.mark.need_serialized_dag(False)
        @pytest.mark.smoke
        def test_registered_markers():
            pass
        """
    )

    result = pytester.runpytest_subprocess("--strict-markers", "-q")

    result.assert_outcomes(passed=1)


def test_removed_environment_marker_errors_instead_of_running(
    pytester: pytest.Pytester,
) -> None:
    """Error on a leftover `environment` marker rather than run the test ungated.

    Parameters:
        pytester: pytest.Pytester running the nested session.
    """

    pytester.makepyfile(
        """
        import pytest

        @pytest.mark.environment("lab")
        def test_needs_lab():
            raise AssertionError("must not run")
        """
    )

    result = pytester.runpytest_subprocess("-q")

    result.assert_outcomes(errors=1)
    result.stdout.fnmatch_lines(["*Marker `environment` was removed*"])


def test_removed_environment_ini_option_is_a_usage_error(pytester: pytest.Pytester) -> None:
    """Reject a leftover `airflow_environments` ini line.

    Parameters:
        pytester: pytest.Pytester running the nested session.
    """

    pytester.makeini("[pytest]\nairflow_environments =\n    lab = sentinel\n")

    result = pytester.runpytest_subprocess("-q")

    assert result.ret == pytest.ExitCode.USAGE_ERROR
    result.stderr.fnmatch_lines(["*`airflow_environments` was removed*"])


def _family_marked_item(marks: dict[str, pytest.Mark]) -> Any:
    """Create a minimal item double carrying zero or more family markers.

    Parameters:
        marks: dict[str, pytest.Mark] mapping marker name to the mark returned for it.

    Returns:
        Any shaped like the item surface `would_family_gate` inspects.
    """

    return SimpleNamespace(get_closest_marker=lambda name: marks.get(name))


def test_would_family_gate_false_when_unmarked(monkeypatch: pytest.MonkeyPatch) -> None:
    """Report no gate for an item without a family marker."""

    monkeypatch.setattr(markers, "installed_family", lambda: AirflowFamily.V3)

    assert markers.would_family_gate(_family_marked_item({})) is False


def test_would_family_gate_false_when_family_matches(monkeypatch: pytest.MonkeyPatch) -> None:
    """Report no gate when the marked family is the installed one."""

    monkeypatch.setattr(markers, "installed_family", lambda: AirflowFamily.V3)
    item = _family_marked_item({"requires_airflow3": pytest.mark.requires_airflow3().mark})

    assert markers.would_family_gate(item) is False


def test_would_family_gate_true_when_family_mismatches(monkeypatch: pytest.MonkeyPatch) -> None:
    """Report a gate when the marked family differs from the installed one."""

    monkeypatch.setattr(markers, "installed_family", lambda: AirflowFamily.V3)
    item = _family_marked_item({"requires_airflow2": pytest.mark.requires_airflow2().mark})

    assert markers.would_family_gate(item) is True


def test_would_family_gate_true_when_no_airflow_installed(monkeypatch: pytest.MonkeyPatch) -> None:
    """Report a gate for either family marker when no Airflow family is installed."""

    monkeypatch.setattr(markers, "installed_family", lambda: None)
    item = _family_marked_item({"requires_airflow2": pytest.mark.requires_airflow2().mark})

    assert markers.would_family_gate(item) is True
