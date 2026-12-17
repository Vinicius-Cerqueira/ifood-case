"""Identidade do código (src/identidade.py): mesma regra do comando sha256sum da docstring.

O valor esperado foi calculado fora do Python, com o comando da docstring (coreutils), sobre a
mesma árvore pequena.
"""

from identidade import arquivos_do_codigo, identidade_codigo


def test_identidade_igual_ao_sha256sum(tmp_path):
    arquivos = {
        "src/a.py": b"print(1)\n",
        "src/pacote/b.py": b"print(2)\n",
        "config/c.json": b"{}\n",
        "databricks.yml": b"bundle: {}\n",
        "src/notas.md": b"fora\n",   # extensão fora da regra
        "README.md": b"fora\n",      # fora dos diretórios da regra
    }
    for caminho, conteudo in arquivos.items():
        (tmp_path / caminho).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / caminho).write_bytes(conteudo)

    assert arquivos_do_codigo(str(tmp_path)) == ["config/c.json", "databricks.yml", "src/a.py", "src/pacote/b.py"]
    assert identidade_codigo(str(tmp_path)) == {
        "sha256": "95ec8441efa22989a9441980df69acb8ad97280b3ea37aa79252c22ff60a6763", "arquivos": 4}
