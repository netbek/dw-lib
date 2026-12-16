from dw_lib.utils.template import render_template
from jinja2 import DebugUndefined, StrictUndefined, TemplateNotFound, UndefinedError
from pathlib import Path

import pytest


class TestRenderTemplate:
    def test_undefined(self):
        """Test that undefined variables render empty by default and preserve source with DebugUndefined."""
        file = Path(__file__).parent / "fixtures" / "template.md"
        actual = render_template(file, context={"a": "Jane"})
        assert actual == "Jane says "
        actual = render_template(file, context={"a": "Jane"}, undefined=DebugUndefined)
        assert actual == "Jane says {{ b }}"

    def test_absolute_path(self, tmp_path: Path):
        """Test that a template renders from an absolute path."""
        file = tmp_path / "template.yaml"
        file.write_text("name: {{ a }}")

        assert render_template(file, context={"a": "Jane"}) == "name: Jane"

    def test_absolute_path_with_parent_segments(self, tmp_path: Path):
        """Test that a template renders from an absolute path containing .. segments."""
        file = tmp_path / "template.yaml"
        file.write_text("name: {{ a }}")
        (tmp_path / "subdir").mkdir()
        file_with_parent = tmp_path / "subdir" / ".." / "template.yaml"

        assert render_template(file_with_parent, context={"a": "Jane"}) == "name: Jane"

    def test_relative_path(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        """Test that a template renders from a path relative to the working directory."""
        (tmp_path / "template.yaml").write_text("name: {{ a }}")
        monkeypatch.chdir(tmp_path)

        assert render_template("template.yaml", context={"a": "Jane"}) == "name: Jane"

    def test_tilde_expansion(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        """Test that a template renders from a path using ~ expansion."""
        (tmp_path / "template.yaml").write_text("name: {{ a }}")
        monkeypatch.setenv("HOME", str(tmp_path))

        assert render_template("~/template.yaml", context={"a": "Jane"}) == "name: Jane"

    def test_env_var_global(self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path):
        """Test that the env_var template global reads the environment and falls back to its default."""
        (tmp_path / "template.yaml").write_text("{{ env_var('FOO', 'bar') }}")
        monkeypatch.setenv("FOO", "baz")

        assert render_template(tmp_path / "template.yaml") == "baz"

        monkeypatch.delenv("FOO")

        assert render_template(tmp_path / "template.yaml") == "bar"

    def test_missing_file(self, tmp_path: Path):
        """Test that rendering a missing template raises TemplateNotFound."""
        with pytest.raises(TemplateNotFound):
            render_template(tmp_path / "missing.yaml")

    def test_strict_undefined(self, tmp_path: Path):
        """Test that StrictUndefined raises on an unknown template variable."""
        file = tmp_path / "template.yaml"
        file.write_text("{{ a }}")

        with pytest.raises(UndefinedError, match="'a' is undefined"):
            render_template(file, undefined=StrictUndefined)

    def test_include_same_directory(self, tmp_path: Path):
        """Test that a template can include another template from its own directory."""
        (tmp_path / "partial.yaml").write_text("partial: {{ a }}")
        file = tmp_path / "template.yaml"
        file.write_text("{% include 'partial.yaml' %}")

        assert render_template(file, context={"a": "Jane"}) == "partial: Jane"

    def test_include_outside_directory_rejected(self, tmp_path: Path):
        """Test that a template cannot include a file outside its own directory."""
        outside = tmp_path / "outside.yaml"
        outside.write_text("secret")
        directory = tmp_path / "templates"
        directory.mkdir()
        file = directory / "template.yaml"
        file.write_text(f"{{% include '{outside}' %}}")

        with pytest.raises(TemplateNotFound):
            render_template(file)
