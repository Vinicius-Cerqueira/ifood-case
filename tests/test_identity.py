"""Compare the code fingerprint with a known sha256sum result from the same sample files."""

from identity import source_files, code_identity


def test_code_identity_matches_sha256sum(tmp_path):
    files = {
        "src/a.py": b"print(1)\n",
        "src/package/b.py": b"print(2)\n",
        "config/c.json": b"{}\n",
        "databricks.yml": b"bundle: {}\n",
        "src/notes.md": b"excluded\n",  # Excluded extension
        "README.md": b"excluded\n",  # Outside the tracked directories
    }
    for path, content in files.items():
        (tmp_path / path).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / path).write_bytes(content)

    assert source_files(str(tmp_path)) == ["config/c.json", "databricks.yml", "src/a.py", "src/package/b.py"]
    assert code_identity(str(tmp_path)) == {
        "sha256": "ed86fc2eb5029e80d5a7e79161602ed7dcd6d55fb3ef29b9b0fcba7dc2b7d721",
        "files": 4,
    }
