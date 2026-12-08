"""
Proxy Authentication Extension
==============================

Creates Chrome extensions for proxy authentication.
Chrome doesn't support proxy authentication via command line,
so we create temporary extensions that handle auth.
"""

import json
import os
import shutil
import tempfile
import zipfile
from urllib.parse import unquote, urlparse

_ALLOWED_PROXY_SCHEMES = frozenset({"http", "https", "socks4", "socks5"})


def _write_private_text(path: str, content: str) -> None:
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    wrapped = False
    try:
        fh = os.fdopen(fd, "w", encoding="utf-8")
        wrapped = True
        with fh:
            fh.write(content)
    except BaseException:
        if not wrapped:
            try:
                os.close(fd)
            except OSError:
                pass
        raise
    os.chmod(path, 0o600)


def create_proxy_auth_extension(
    proxy_host: str,
    proxy_port: int,
    proxy_user: str,
    proxy_pass: str,
    proxy_scheme: str = "http",
) -> str:
    """
    Create a Chrome extension for proxy authentication.

    Chrome doesn't support proxy authentication via command line,
    so we create a temporary extension that handles auth.

    Args:
        proxy_host: Proxy hostname
        proxy_port: Proxy port
        proxy_user: Proxy username
        proxy_pass: Proxy password
        proxy_scheme: Proxy scheme (http, https, socks4, socks5)

    Returns:
        Path to the created extension zip file
    """
    scheme = str(proxy_scheme or "http").strip().lower()
    if scheme not in _ALLOWED_PROXY_SCHEMES:
        raise ValueError(f"Unsupported proxy scheme: {scheme!r}")
    port = int(proxy_port)
    if not (1 <= port <= 65535):
        raise ValueError("Invalid proxy port")
    manifest_json = """
{
    "version": "1.0.0",
    "manifest_version": 2,
    "name": "Chrome Proxy Auth",
    "permissions": [
        "proxy",
        "tabs",
        "unlimitedStorage",
        "storage",
        "<all_urls>",
        "webRequest",
        "webRequestBlocking"
    ],
    "background": {
        "scripts": ["background.js"]
    },
    "minimum_chrome_version":"22.0.0"
}
"""

    background_js = """
var proxyConfig = {
    mode: "fixed_servers",
    rules: {
        singleProxy: {
            scheme: """ + json.dumps(scheme) + """,
            host: """ + json.dumps(str(proxy_host)) + """,
            port: parseInt(""" + json.dumps(str(port)) + """)
        },
        bypassList: ["localhost"]
    }
};

var proxyAuth = {
    username: """ + json.dumps(str(proxy_user)) + """,
    password: """ + json.dumps(str(proxy_pass)) + """
};

chrome.proxy.settings.set({value: proxyConfig, scope: "regular"}, function() {});

function callbackFn(details) {
    return {
        authCredentials: {
            username: proxyAuth.username,
            password: proxyAuth.password
        }
    };
}

chrome.webRequest.onAuthRequired.addListener(
    callbackFn,
    {urls: ["<all_urls>"]},
    ['blocking']
);

function updateProxy(host, port, username, password) {
    proxyAuth.username = username;
    proxyAuth.password = password;
    proxyConfig.rules.singleProxy.host = host;
    proxyConfig.rules.singleProxy.port = parseInt(port);
    chrome.proxy.settings.set({value: proxyConfig, scope: "regular"}, function() {});
    return "ok";
}
"""

    # Create temp directory for extension with restricted permissions
    extension_dir = tempfile.mkdtemp(prefix='chrome_proxy_')
    try:
        os.chmod(extension_dir, 0o700)

        manifest_path = os.path.join(extension_dir, 'manifest.json')
        _write_private_text(manifest_path, manifest_json)

        bg_path = os.path.join(extension_dir, 'background.js')
        _write_private_text(bg_path, background_js)

        zip_path = os.path.join(extension_dir, 'proxy_auth.zip')
        zip_fd = os.open(zip_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        zip_wrapped = False
        try:
            zf_stream = os.fdopen(zip_fd, 'wb')
            zip_wrapped = True
            with zf_stream:
                with zipfile.ZipFile(zf_stream, 'w') as zf:
                    zf.write(manifest_path, 'manifest.json')
                    zf.write(bg_path, 'background.js')
        except BaseException:
            if not zip_wrapped:
                try:
                    os.close(zip_fd)
                except OSError:
                    pass
            raise
        os.chmod(zip_path, 0o600)

        # Remove duplicate plaintext files once zipped
        for plaintext_path in (manifest_path, bg_path):
            try:
                os.unlink(plaintext_path)
            except OSError:
                pass

        return zip_path
    except BaseException:
        shutil.rmtree(extension_dir, ignore_errors=True)
        raise


def parse_proxy_url(proxy_url: str) -> dict:
    """
    Parse proxy URL into components.

    Args:
        proxy_url: Proxy URL like http://user:pass@host:port

    Returns:
        Dict with host, port, username, password, scheme
    """
    parsed = urlparse(proxy_url)
    host = parsed.hostname or ''
    if not host:
        raise ValueError("Invalid proxy URL: missing hostname")
    port = 8080 if parsed.port is None else int(parsed.port)
    if not (1 <= port <= 65535):
        raise ValueError("Invalid proxy URL: port out of range")
    scheme = (parsed.scheme or 'http').lower()
    if scheme not in _ALLOWED_PROXY_SCHEMES:
        raise ValueError(f"Unsupported proxy scheme: {scheme!r}")
    return {
        'host': host,
        'port': port,
        'username': unquote(parsed.username) if parsed.username is not None else None,
        'password': unquote(parsed.password) if parsed.password is not None else None,
        'scheme': scheme,
    }
