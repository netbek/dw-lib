from dw_lib.peerdb import find_config_file, PeerDB
from pathlib import Path
from pydantic import ValidationError

import pytest

ENGINE_VALUES = [
    "CH_ENGINE_REPLACING_MERGE_TREE",
    "CH_ENGINE_MERGE_TREE",
    "CH_ENGINE_NULL",
    "CH_ENGINE_REPLICATED_REPLACING_MERGE_TREE",
    "CH_ENGINE_REPLICATED_MERGE_TREE",
    "CH_ENGINE_COALESCING_MERGE_TREE",
]


def make_peerdb(tmp_path: Path, table_mapping: str) -> PeerDB:
    """Write a PeerDB config with one mirror and return the client."""
    config_file = tmp_path / "peerdb.yaml"
    config_file.write_text(
        "client:\n"
        "  peerdb_ui_url: http://localhost:3000\n"
        "mirrors:\n"
        "  cdc_one:\n"
        "    source_name: source\n"
        "    destination_name: destination\n"
        "    table_mappings:\n"
        f"{table_mapping}"
    )

    return PeerDB(config_file=config_file)


def minimal_table_mapping(extra: str = "") -> str:
    """Return an indented table mapping with optional extra lines."""
    mapping = (
        "      - source_table_identifier: public.table_1\n"
        "        destination_table_identifier: table_1\n"
    )

    return mapping + extra


class TestConfigMirrorTableMapping:
    """Offline tests for mirror table mapping config parsing."""

    def test_full_table_mapping_parses(self, tmp_path: Path):
        """Verify every table mapping option is parsed."""
        peerdb = make_peerdb(
            tmp_path,
            minimal_table_mapping(
                "        partition_key: id\n"
                "        exclude: [password]\n"
                "        engine: CH_ENGINE_REPLICATED_MERGE_TREE\n"
                "        sharding_key: rand()\n"
                "        policy_name: default\n"
                "        partition_by_expr: toYYYYMM(modified_at)\n"
                "        columns:\n"
                "          - source_name: id\n"
                "            destination_name: id\n"
                "            destination_type: UInt64\n"
                "            ordering: 1\n"
                "            partitioning: 1\n"
                "            nullable_enabled: false\n"
            ),
        )
        table_mapping = peerdb.config.mirrors[0].table_mappings[0]

        assert table_mapping.source_table_identifier == "public.table_1"
        assert table_mapping.destination_table_identifier == "table_1"
        assert table_mapping.partition_key == "id"
        assert table_mapping.exclude == ["password"]
        assert table_mapping.engine == "CH_ENGINE_REPLICATED_MERGE_TREE"
        assert table_mapping.sharding_key == "rand()"
        assert table_mapping.policy_name == "default"
        assert table_mapping.partition_by_expr == "toYYYYMM(modified_at)"

        column_setting = table_mapping.columns[0]

        assert column_setting.source_name == "id"
        assert column_setting.destination_name == "id"
        assert column_setting.destination_type == "UInt64"
        assert column_setting.ordering == 1
        assert column_setting.partitioning == 1
        assert column_setting.nullable_enabled is False

    def test_minimal_table_mapping_defaults_to_none(self, tmp_path: Path):
        """Verify table mapping options are unset by default."""
        peerdb = make_peerdb(tmp_path, minimal_table_mapping())
        table_mapping = peerdb.config.mirrors[0].table_mappings[0]

        assert table_mapping.partition_key is None
        assert table_mapping.columns is None
        assert table_mapping.engine is None
        assert table_mapping.sharding_key is None
        assert table_mapping.policy_name is None
        assert table_mapping.partition_by_expr is None

    def test_model_dump_includes_table_mapping_options(self, tmp_path: Path):
        """Verify table mapping options survive model_dump for the API payload."""
        peerdb = make_peerdb(
            tmp_path,
            minimal_table_mapping(
                "        partition_key: id\n"
                "        engine: CH_ENGINE_MERGE_TREE\n"
                "        columns:\n"
                "          - source_name: id\n"
                "            ordering: 1\n"
            ),
        )
        dumped = peerdb.config.mirrors[0].model_dump()
        table_mapping = dumped["table_mappings"][0]

        assert table_mapping["partition_key"] == "id"
        assert table_mapping["engine"] == "CH_ENGINE_MERGE_TREE"
        assert table_mapping["columns"] == [
            {
                "source_name": "id",
                "destination_name": None,
                "destination_type": None,
                "ordering": 1,
                "partitioning": None,
                "nullable_enabled": None,
            }
        ]

    @pytest.mark.parametrize("engine", ENGINE_VALUES)
    def test_every_engine_value_accepted(self, tmp_path: Path, engine: str):
        """Verify all backend engine values are accepted."""
        peerdb = make_peerdb(tmp_path, minimal_table_mapping(f"        engine: {engine}\n"))
        table_mapping = peerdb.config.mirrors[0].table_mappings[0]

        assert table_mapping.engine == engine

    def test_unknown_engine_rejected(self, tmp_path: Path):
        """Verify an engine value the backend does not define is rejected."""
        peerdb = make_peerdb(tmp_path, minimal_table_mapping("        engine: CH_ENGINE_UNKNOWN\n"))

        with pytest.raises(ValidationError):
            peerdb.config  # noqa: B018

    def test_column_setting_requires_source_name(self, tmp_path: Path):
        """Verify a column setting without source_name is rejected."""
        peerdb = make_peerdb(
            tmp_path,
            minimal_table_mapping(
                "        columns:\n          - destination_name: id\n",
            ),
        )

        with pytest.raises(ValidationError):
            peerdb.config  # noqa: B018


class TestConfigClient:
    """Tests for flat PeerDB client timeout settings."""

    def test_defaults(self, tmp_path: Path):
        """Verify client timeouts have the documented defaults."""
        peerdb = make_peerdb(tmp_path, minimal_table_mapping())
        client = peerdb.config.client

        assert client.connect_timeout == 5
        assert client.read_timeout == 60
        assert client.polling_interval == 1.0
        assert client.settings_update_read_timeout == 60
        assert client.peer_create_read_timeout == 90
        assert client.peer_drop_read_timeout == 60
        assert client.mirror_create_read_timeout == 300
        assert client.mirror_drop_read_timeout == 900
        assert client.mirror_pause_read_timeout == 60
        assert client.mirror_resume_read_timeout == 60
        assert client.mirror_resync_read_timeout == 900
        assert client.mirror_drop_polling_timeout == 600
        assert client.mirror_pause_polling_timeout == 120
        assert client.mirror_resume_polling_timeout == 180
        assert client.mirror_resync_polling_timeout == 300

    def test_overrides(self, tmp_path: Path):
        """Verify every flat client timeout can be overridden."""
        config_file = tmp_path / "peerdb.yaml"
        config_file.write_text(
            "client:\n"
            "  peerdb_ui_url: http://localhost:3000\n"
            "  connect_timeout: 1\n"
            "  read_timeout: 2\n"
            "  polling_interval: 0.5\n"
            "  settings_update_read_timeout: 3\n"
            "  peer_create_read_timeout: 4\n"
            "  peer_drop_read_timeout: 5\n"
            "  mirror_create_read_timeout: 6\n"
            "  mirror_drop_read_timeout: 7\n"
            "  mirror_pause_read_timeout: 8\n"
            "  mirror_resume_read_timeout: 9\n"
            "  mirror_resync_read_timeout: 10\n"
            "  mirror_drop_polling_timeout: 11\n"
            "  mirror_pause_polling_timeout: 12\n"
            "  mirror_resume_polling_timeout: 13\n"
            "  mirror_resync_polling_timeout: 14\n"
        )
        client = PeerDB(config_file).config.client

        assert client.connect_timeout == 1
        assert client.read_timeout == 2
        assert client.polling_interval == 0.5
        assert client.settings_update_read_timeout == 3
        assert client.peer_create_read_timeout == 4
        assert client.peer_drop_read_timeout == 5
        assert client.mirror_create_read_timeout == 6
        assert client.mirror_drop_read_timeout == 7
        assert client.mirror_pause_read_timeout == 8
        assert client.mirror_resume_read_timeout == 9
        assert client.mirror_resync_read_timeout == 10
        assert client.mirror_drop_polling_timeout == 11
        assert client.mirror_pause_polling_timeout == 12
        assert client.mirror_resume_polling_timeout == 13
        assert client.mirror_resync_polling_timeout == 14

    def test_polling_interval_must_be_positive(self, tmp_path: Path):
        """Verify a non-positive polling interval is rejected."""
        config_file = tmp_path / "peerdb.yaml"
        config_file.write_text(
            "client:\n  peerdb_ui_url: http://localhost:3000\n  polling_interval: 0\n"
        )
        peerdb = PeerDB(config_file)

        with pytest.raises(ValidationError):
            peerdb.config  # noqa: B018


class TestConfigPathResolution:
    """Tests for config file path normalisation and rendering."""

    def write_config(self, config_file: Path) -> Path:
        """Write a minimal PeerDB config and return its path."""
        config_file.parent.mkdir(parents=True, exist_ok=True)
        config_file.write_text("client:\n  peerdb_ui_url: http://localhost:3000\n")

        return config_file

    def test_find_config_file_resolves_parent_segments(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ):
        """Test that PEERDB_CONFIG_FILE with .. returns a canonical path."""
        config_file = self.write_config(tmp_path / "admin" / "peerdb.yaml")
        (tmp_path / "admin" / "sub").mkdir()
        config_with_parent = tmp_path / "admin" / "sub" / ".." / "peerdb.yaml"
        monkeypatch.setenv("PEERDB_CONFIG_FILE", str(config_with_parent))

        assert find_config_file() == config_file.resolve()

    def test_find_config_file_relative_path(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        """Test that a relative PEERDB_CONFIG_FILE resolves from the cwd."""
        config_file = self.write_config(tmp_path / "peerdb.yaml")
        monkeypatch.chdir(tmp_path)
        monkeypatch.setenv("PEERDB_CONFIG_FILE", "peerdb.yaml")

        assert find_config_file() == config_file.resolve()

    def test_find_config_file_expands_tilde(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
        """Test that PEERDB_CONFIG_FILE expands ~."""
        config_file = self.write_config(tmp_path / "peerdb.yaml")
        monkeypatch.setenv("HOME", str(tmp_path))
        monkeypatch.setenv("PEERDB_CONFIG_FILE", "~/peerdb.yaml")

        assert find_config_file() == config_file.resolve()

    def test_find_config_file_missing_keeps_original_error_message(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ):
        """Test that the error message reports the path as configured."""
        missing = str(tmp_path / "missing" / ".." / "peerdb.yaml")
        monkeypatch.setenv("PEERDB_CONFIG_FILE", missing)

        with pytest.raises(FileNotFoundError, match="PEERDB_CONFIG_FILE"):
            find_config_file()

    def test_config_with_parent_segments(self, tmp_path: Path):
        """Test that PeerDB renders a config path containing .. segments."""
        self.write_config(tmp_path / "admin" / "peerdb.yaml")
        (tmp_path / "admin" / "sub").mkdir()
        config_with_parent = tmp_path / "admin" / "sub" / ".." / "peerdb.yaml"

        assert str(PeerDB(config_file=config_with_parent).config.client.peerdb_ui_url) == (
            "http://localhost:3000/"
        )

    def test_config_from_env_with_parent_segments(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ):
        """Test that PeerDB renders PEERDB_CONFIG_FILE containing .. segments."""
        self.write_config(tmp_path / "admin" / "peerdb.yaml")
        (tmp_path / "admin" / "sub").mkdir()
        monkeypatch.setenv(
            "PEERDB_CONFIG_FILE", str(tmp_path / "admin" / "sub" / ".." / "peerdb.yaml")
        )

        assert str(PeerDB().config.client.peerdb_ui_url) == "http://localhost:3000/"
