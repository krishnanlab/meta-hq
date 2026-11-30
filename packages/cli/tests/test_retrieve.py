"""
Unit tests for the retrieve CLI commands.

Author: Parker Hicks
Date: 2026-11-30

Last updated: 2026-11-30 by Parker Hicks
"""

import click
import pytest

from metahq_cli.commands.retrieve import validate_age_terms


class TestValidateAgeTerms:
    """tests for the `retrieve age --terms` click callback"""

    def test_returns_all_unchanged(self):
        assert validate_age_terms(None, None, "all") == "all"

    @pytest.mark.parametrize(
        ("value", "expected"),
        [
            ("fetus", "fetus"),
            ("fetus,adult", "fetus,adult"),
            ("fetus, adult", "fetus,adult"),
        ],
        ids=["single", "comma_separated", "strips_whitespace"],
    )
    def test_accepts_supported_comma_separated_terms(self, value, expected):
        assert validate_age_terms(None, None, value) == expected

    @pytest.mark.parametrize(
        ("value", "bad_term"),
        [
            ("infnat", "infnat"),
            ("fetus,infnat", "infnat"),
        ],
        ids=["single_bad", "one_bad_among_good"],
    )
    def test_rejects_unsupported_comma_separated_terms(self, value, bad_term):
        with pytest.raises(click.BadParameter, match=bad_term):
            validate_age_terms(None, None, value)

    def test_returns_path_for_valid_terms_file(self, tmp_path):
        terms_file = tmp_path / "ages.txt"
        terms_file.write_text("elderly_adult\ninfant\nfetus\n")

        assert validate_age_terms(None, None, str(terms_file)) == str(terms_file)

    def test_rejects_terms_file_with_unsupported_term(self, tmp_path):
        """regression: unsupported terms in a file were previously accepted"""
        terms_file = tmp_path / "ages.txt"
        terms_file.write_text("fetus\ninfnat\n")

        with pytest.raises(click.BadParameter, match="infnat"):
            validate_age_terms(None, None, str(terms_file))

    def test_accepts_terms_file_with_blank_lines(self, tmp_path):
        terms_file = tmp_path / "ages.txt"
        terms_file.write_text("fetus\n\nadult\n\n")

        assert validate_age_terms(None, None, str(terms_file)) == str(terms_file)

    def test_rejects_empty_terms_file(self, tmp_path):
        terms_file = tmp_path / "ages.txt"
        terms_file.write_text("\n\n")

        with pytest.raises(click.BadParameter, match="contains no age groups"):
            validate_age_terms(None, None, str(terms_file))
