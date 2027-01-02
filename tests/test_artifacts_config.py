"""Artifact store containment and integrity; config loading rules."""

import json

import pytest

from celestia_plugin.artifacts import ArtifactError, ArtifactStore
from celestia_plugin.config import ConfigError, load_config, require


def test_register_computes_size_and_sha(tmp_path):
    store = ArtifactStore(tmp_path / "root")
    (store.job_dir("jobabc123") / "out.bin").write_bytes(b"\x00" * 128)
    artifact = store.register("jobabc123", "out.bin")
    assert artifact.size == 128
    assert len(artifact.sha256) == 64
    assert store.get(artifact.id).filename == "out.bin"


def test_register_missing_file_rejected(tmp_path):
    store = ArtifactStore(tmp_path / "root")
    store.job_dir("jobabc123")
    with pytest.raises(ArtifactError):
        store.register("jobabc123", "ghost.bin")


def test_filename_traversal_rejected(tmp_path):
    store = ArtifactStore(tmp_path / "root")
    (tmp_path / "secret.txt").write_text("top secret")
    with pytest.raises(ArtifactError):
        store.register("jobabc123", "../secret.txt")
    with pytest.raises(ArtifactError):
        store.register("jobabc123", "sub/dir.txt")


def test_invalid_job_id_rejected(tmp_path):
    store = ArtifactStore(tmp_path / "root")
    with pytest.raises(ArtifactError):
        store.job_dir("../escape")
    with pytest.raises(ArtifactError):
        store.register("BAD_ID", "x.bin")


def test_symlink_in_job_dir_rejected(tmp_path):
    """M2 mutation evidence demanded this: deleting path_of containment once
    left the whole suite green. These tests must go red if containment or
    the symlink rejection regresses."""
    store = ArtifactStore(tmp_path / "root")
    outside = tmp_path / "outside.txt"
    outside.write_text("top secret")
    link = store.job_dir("jobabc123") / "leak.bin"
    link.symlink_to(outside)
    with pytest.raises(ArtifactError):
        store.register("jobabc123", "leak.bin")


def test_path_of_containment_even_for_crafted_ids(tmp_path):
    """path_of is the last line of defense: an entry whose stored filename
    somehow points outside the root must raise, not resolve."""
    from celestia_plugin.artifacts import Artifact

    store = ArtifactStore(tmp_path / "root")
    hostile = Artifact(id="bad000000001", job_id="jobabc123", filename="../../outside.txt", size=1, sha256="0" * 64)
    with pytest.raises(ArtifactError):
        store.path_of(hostile)


def test_list_scopes_by_job(tmp_path):
    store = ArtifactStore(tmp_path / "root")
    for job in ("job000000001", "job000000002"):
        (store.job_dir(job) / "f.bin").write_bytes(b"x")
        store.register(job, "f.bin")
    assert len(store.list()) == 2
    assert len(store.list("job000000001")) == 1


def test_config_env_overlay_and_json_values(monkeypatch):
    monkeypatch.setenv("CELESTIA_PLUGIN_PORT", "8080")
    monkeypatch.setenv("CELESTIA_PLUGIN_TAGS", '["a","b"]')
    monkeypatch.setenv("CELESTIA_PLUGIN_NAME", "plain-string")
    monkeypatch.setenv("OTHER_PREFIX_X", "1")
    cfg = load_config(env_prefix="CELESTIA_PLUGIN_")
    assert cfg["port"] == 8080
    assert cfg["tags"] == ["a", "b"]
    assert cfg["name"] == "plain-string"
    assert "x" not in cfg


def test_config_env_wins_over_file(tmp_path, monkeypatch):
    cfg_file = tmp_path / "plugin.json"
    cfg_file.write_text(json.dumps({"port": 1, "from_file": True}))
    monkeypatch.setenv("CELESTIA_PLUGIN_PORT", "2")
    cfg = load_config(env_prefix="CELESTIA_PLUGIN_", file_path=str(cfg_file))
    assert cfg["port"] == 2
    assert cfg["from_file"] is True


def test_ensure_prerequisites_symmetric_env_names(tmp_path, monkeypatch):
    """R2 F11: both knobs must be honurable, not just the token one."""
    from celestia_plugin.engine import ensure_prerequisites

    monkeypatch.delenv("CELESTIA_ENGINE_TOKEN", raising=False)
    monkeypatch.delenv("CELESTIA_ENGINE_ARTIFACTS", raising=False)
    with pytest.raises(ConfigError):
        ensure_prerequisites("MY_TOKEN_VAR", "MY_ARTIFACTS_VAR")  # nothing set
    monkeypatch.setenv("MY_TOKEN_VAR", "t")
    with pytest.raises(ConfigError):
        ensure_prerequisites("MY_TOKEN_VAR", "MY_ARTIFACTS_VAR")  # artifacts missing
    d = tmp_path / "arts"
    d.mkdir()
    monkeypatch.setenv("MY_ARTIFACTS_VAR", str(d))
    ensure_prerequisites("MY_TOKEN_VAR", "MY_ARTIFACTS_VAR")  # both honoured


def test_config_missing_file_and_required_key(tmp_path):
    with pytest.raises(ConfigError):
        load_config(file_path=str(tmp_path / "absent.json"))
    (tmp_path / "c.json").write_text("{}")
    cfg = load_config(file_path=str(tmp_path / "c.json"))
    with pytest.raises(ConfigError):
        require(cfg, "token", str)


def test_artifact_control_chars_dot_symlink_dir_and_post_register_swap(tmp_path):
    store = ArtifactStore(tmp_path / "root")
    job_dir = store.job_dir("jobabc123")
    # Control chars, NUL, empty, dot-prefixed filenames rejected.
    (job_dir / ".hidden").write_bytes(b"x")
    (job_dir / "ok.txt").write_bytes(b"hello")
    for bad_name in ("", ".hidden", ".", "..", "a\x00b", "a\nb", "a\x7fb", 123):
        with pytest.raises(ArtifactError):
            store.register("jobabc123", bad_name)  # type: ignore[arg-type]

    # Trailing newline in job_id must be rejected (fullmatch, not $).
    with pytest.raises(ArtifactError):
        store.job_dir("jobabc123\n")
    with pytest.raises(ArtifactError):
        store.register("jobabc123\n", "ok.txt")

    # Directory with regular file name must be rejected.
    (job_dir / "subdir").mkdir()
    with pytest.raises(ArtifactError):
        store.register("jobabc123", "subdir")

    # Symlink swapped in AFTER registration must be caught by path_of.
    art = store.register("jobabc123", "ok.txt")
    target = job_dir / "ok.txt"
    target.unlink()
    outside = tmp_path / "outside.txt"
    outside.write_bytes(b"secret")
    target.symlink_to(outside)
    with pytest.raises(ArtifactError):
        store.path_of(art)

    # Crafted Artifact with bad job_id rejected by path_of.
    from celestia_plugin.artifacts import Artifact

    bad_job = Artifact(id="bad000000002", job_id="../outside", filename="x.txt", size=1, sha256="0" * 64)
    with pytest.raises(ArtifactError):
        store.path_of(bad_job)


def test_engine_main_entry_and_validation(tmp_path, monkeypatch):
    from celestia_plugin.engine import EngineServer, main_entry

    # Blank token rejected at EngineServer construction.
    with pytest.raises(ValueError):
        EngineServer(name="t", version="0.1.0", token="   ")
    # Out-of-range port fails loud with exit code 2.
    rc = main_entry(["--port", "70000"], name="t", version="0.1.0", build=lambda _t, _d: None)  # type: ignore[arg-type,return-value]
    assert rc == 2

    # main_entry works from a non-main thread (signal registration skipped cleanly).
    import threading

    arts = tmp_path / "arts"
    arts.mkdir()
    monkeypatch.setenv("TEST_TOK", "tok-secret")
    monkeypatch.setenv("TEST_ARTS", str(arts))
    served: list[tuple[str, int]] = []

    class _FakeEngine:
        def serve(self, host: str, port: int) -> None:
            served.append((host, port))

    err_rc: list[int] = []

    def run_in_thread():
        err_rc.append(
            main_entry(
                ["--host", "127.0.0.1", "--port", "0", "--token-env", "TEST_TOK", "--artifacts-env", "TEST_ARTS"],
                name="t",
                version="0.1.0",
                build=lambda tok, d: _FakeEngine(),  # type: ignore[arg-type,return-value]
            )
        )

    th = threading.Thread(target=run_in_thread)
    th.start()
    th.join(5)
    assert err_rc == [0]
    assert served == [("127.0.0.1", 0)]
