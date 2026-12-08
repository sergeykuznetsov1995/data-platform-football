"""Unit tests for scrapers.base.browser.proxy_extension."""

from __future__ import annotations

import os
import stat
import zipfile

import pytest

from scrapers.base.browser.proxy_extension import (
    create_proxy_auth_extension,
    parse_proxy_url,
)


@pytest.mark.unit
class TestParseProxyUrl:
    def test_unquotes_credentials_and_keeps_scheme(self):
        parsed = parse_proxy_url("socks5://user%40name:p%3Ass%2Fword@proxy.invalid:1080")
        assert parsed == {
            "host": "proxy.invalid",
            "port": 1080,
            "username": "user@name",
            "password": "p:ss/word",
            "scheme": "socks5",
        }

    def test_defaults_port_when_missing(self):
        parsed = parse_proxy_url("http://proxy.invalid")
        assert parsed["port"] == 8080
        assert parsed["scheme"] == "http"

    def test_rejects_missing_host_or_bad_scheme(self):
        with pytest.raises(ValueError, match="missing hostname"):
            parse_proxy_url("http://:8080")
        with pytest.raises(ValueError, match="Unsupported proxy scheme"):
            parse_proxy_url("ftp://proxy.invalid:8080")


@pytest.mark.unit
class TestCreateProxyAuthExtension:
    def test_creates_private_zip_and_removes_plaintext_files(self, tmp_path):
        zip_path = create_proxy_auth_extension(
            proxy_host="proxy.invalid",
            proxy_port=9000,
            proxy_user="alice",
            proxy_pass="s3cr3t!",
            proxy_scheme="socks5",
        )
        ext_dir = os.path.dirname(zip_path)
        try:
            assert os.path.exists(zip_path)
            assert stat.S_IMODE(os.stat(ext_dir).st_mode) == 0o700
            assert stat.S_IMODE(os.stat(zip_path).st_mode) == 0o600
            # Plaintext copies must not remain beside the zip.
            assert sorted(os.listdir(ext_dir)) == ["proxy_auth.zip"]

            with zipfile.ZipFile(zip_path, "r") as zf:
                assert sorted(zf.namelist()) == ["background.js", "manifest.json"]
                bg = zf.read("background.js").decode("utf-8")
                assert 'scheme: "socks5"' in bg
                assert '"proxy.invalid"' in bg
                assert '"alice"' in bg
                assert '"s3cr3t!"' in bg
        finally:
            if os.path.exists(ext_dir):
                for entry in os.listdir(ext_dir):
                    os.unlink(os.path.join(ext_dir, entry))
                os.rmdir(ext_dir)

    def test_rejects_invalid_scheme_and_cleans_up(self):
        with pytest.raises(ValueError, match="Unsupported proxy scheme"):
            create_proxy_auth_extension("proxy.invalid", 8080, "u", "p", proxy_scheme="ftp")

    def test_cleans_up_temp_dir_on_zip_error(self, monkeypatch, tmp_path):
        created_dirs = []
        real_mkdtemp = __import__("tempfile").mkdtemp

        def spy_mkdtemp(prefix=""):
            d = real_mkdtemp(prefix=prefix, dir=str(tmp_path))
            created_dirs.append(d)
            return d

        def boom(*_args, **_kwargs):
            raise OSError("disk full")

        monkeypatch.setattr("scrapers.base.browser.proxy_extension.tempfile.mkdtemp", spy_mkdtemp)
        monkeypatch.setattr("scrapers.base.browser.proxy_extension.zipfile.ZipFile", boom)

        with pytest.raises(OSError, match="disk full"):
            create_proxy_auth_extension("proxy.invalid", 8080, "u", "p")

        assert len(created_dirs) == 1
        assert not os.path.exists(created_dirs[0])
