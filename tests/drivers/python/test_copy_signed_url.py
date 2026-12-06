import gzip
import http.server
import threading

import pytest

from test_shell_copy import _run_shell, pytestmark


@pytest.mark.parametrize(("name", "query", "fmt"), [
    ("rows.PARQUET", "sig=a.csv", "parquet"),
    ("rows.CsV.GZ", "sig=a.parquet", "csv"),
])
def test_copy_signed_url(tmp_path, name, query, fmt):
    target = tmp_path / name
    if fmt == "csv":
        target.write_bytes(gzip.compress(b"42\n"))
    else:
        result = _run_shell(f"COPY (SELECT 42 AS id) TO '{target}' (FORMAT parquet);")
        assert result.returncode == 0, result.stderr

    class SignedFile(http.server.SimpleHTTPRequestHandler):
        def send_head(self):
            if self.path != f"/{name}?{query}":
                self.send_error(403)
                return None
            return super().send_head()

    def handler(*args):
        return SignedFile(*args, directory=tmp_path)

    with http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler) as server:
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            url = f"http://127.0.0.1:{server.server_port}/{name}?{query}"
            result = _run_shell(
                f"CREATE TEMP TABLE imported(id INT);\n"
                f"COPY imported FROM '{url}' (FORMAT {fmt});\n"
                f"COPY imported FROM '{url}';\n"
                f"SET VARIABLE source = '{url}';\n"
                "COPY imported FROM (getvariable('source'));\n"
                f"INSERT INTO imported SELECT * FROM '{url}';\n"
                "SELECT sum(id) FROM imported;\n",
                extra_args=["-A", "-t", "--bail"],
            )
        finally:
            server.shutdown()
            thread.join()
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip().splitlines()[-1] == "168"
