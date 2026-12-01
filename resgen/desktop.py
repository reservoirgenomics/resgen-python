"""Install and update the Resgen desktop app (macOS, Apple Silicon).

The app's release folder holds what electron-builder writes to build/dist:
latest-mac.yml, which names the current version and its zip, and the zip itself.
`resgen desktop install` downloads that zip, checks its size and SHA-512 against
latest-mac.yml, unpacks it with ditto and puts Resgen.app in /Applications (or
~/Applications when /Applications isn't writable).
"""
import base64
import hashlib
import os
import plistlib
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from urllib.parse import urljoin, urlparse

import click
import requests
import yaml

from . import __version__

APP_NAME = "Resgen.app"
# Where releases are published (resgen-desktop-prototype's publish.sh). The app checks
# the same folder for updates. --url or RESGEN_DESKTOP_URL installs from another one.
DEFAULT_RELEASES_URL = "https://downloads.resgen.io/desktop/"
# Names this client in the download logs, to tell installs from crawlers and scanners.
HEADERS = {"User-Agent": f"resgen-python/{__version__} (desktop install)"}


def releases_url(url):
    url = url or os.environ.get("RESGEN_DESKTOP_URL") or DEFAULT_RELEASES_URL
    parsed = urlparse(url)
    if parsed.scheme != "https" and parsed.hostname not in ("127.0.0.1", "localhost"):
        raise click.ClickException(f"Release URL must use https: {url}")
    return url if url.endswith("/") else url + "/"


def check_platform():
    if sys.platform != "darwin":
        raise click.ClickException("The Resgen desktop app is only available for macOS.")
    # Ask the hardware: an Intel Python under Rosetta reports x86_64 on Apple Silicon.
    result = subprocess.run(
        ["sysctl", "-n", "hw.optional.arm64"], capture_output=True, text=True
    )
    if result.stdout.strip() != "1":
        raise click.ClickException("The Resgen desktop app needs an Apple Silicon Mac.")


def default_dest():
    applications = Path("/Applications")
    if os.access(applications, os.W_OK):
        return applications
    return Path.home() / "Applications"


def installed_version(app):
    try:
        with open(app / "Contents" / "Info.plist", "rb") as f:
            return plistlib.load(f).get("CFBundleShortVersionString")
    except (FileNotFoundError, plistlib.InvalidFileException):
        return None


def latest_release(base):
    response = requests.get(urljoin(base, "latest-mac.yml"), headers=HEADERS, timeout=30)
    response.raise_for_status()
    info = yaml.safe_load(response.text)
    zips = [f for f in info.get("files", []) if f["url"].endswith(".zip")]
    if not zips:
        raise click.ClickException("latest-mac.yml lists no zip to download.")
    return info["version"], zips[0]


def download(url, size, sha512, dest):
    digest = hashlib.sha512()
    with requests.get(url, headers=HEADERS, stream=True, timeout=60) as response:
        response.raise_for_status()
        with open(dest, "wb") as f, click.progressbar(
            length=size, label="Downloading", show_pos=False
        ) as bar:
            for chunk in response.iter_content(chunk_size=1 << 20):
                f.write(chunk)
                digest.update(chunk)
                bar.update(len(chunk))
    if dest.stat().st_size != size:
        raise click.ClickException("The download is incomplete. Try again.")
    if base64.b64encode(digest.digest()).decode() != sha512:
        raise click.ClickException("The download doesn't match its checksum. Try again.")


def is_running(app):
    executable = str(app / "Contents" / "MacOS" / "Resgen")
    result = subprocess.run(["pgrep", "-f", executable], capture_output=True)
    return result.returncode == 0


def install_app(url, dest, force, require_installed):
    check_platform()
    base = releases_url(url)
    dest = Path(dest).expanduser() if dest else default_dest()
    app = dest / APP_NAME

    current = installed_version(app)
    if require_installed and current is None:
        raise click.ClickException(
            f"Resgen isn't installed in {dest}. Run `resgen desktop install`."
        )
    version, zip_info = latest_release(base)
    if current == version and not force:
        click.echo(f"Resgen {version} is already installed in {dest}.")
        return
    if is_running(app):
        raise click.ClickException("Quit Resgen first, then run this again.")

    dest.mkdir(parents=True, exist_ok=True)
    # Unpack next to the destination so the final move is a rename on one volume.
    with tempfile.TemporaryDirectory(dir=dest, prefix=".resgen-install-") as tmp:
        tmp = Path(tmp)
        archive = tmp / "Resgen.zip"
        download(urljoin(base, zip_info["url"]), zip_info["size"], zip_info["sha512"], archive)
        click.echo("Unpacking")
        # ditto keeps the symlinks and permissions the app bundle needs.
        subprocess.run(["ditto", "-x", "-k", str(archive), str(tmp / "new")], check=True)
        archive.unlink()
        new_app = tmp / "new" / APP_NAME
        if installed_version(new_app) != version:
            raise click.ClickException("The download doesn't contain the expected app.")
        if app.exists():
            app.rename(tmp / "old.app")
        new_app.rename(app)

    action = f"Updated Resgen {current} to" if current else "Installed Resgen"
    click.echo(f"{action} {version} in {dest}.")


def install_or_explain(url, dest, force, require_installed):
    try:
        install_app(url, dest, force, require_installed)
    except requests.RequestException as error:
        raise click.ClickException(f"Could not download the release: {error}")


@click.group()
def desktop():
    """Install and update the Resgen desktop app (macOS)."""


url_option = click.option(
    "--url", default=None, help="Release folder holding latest-mac.yml (default RESGEN_DESKTOP_URL, else downloads.resgen.io)"
)
dest_option = click.option(
    "--dest", default=None, help="Folder to install into (default /Applications or ~/Applications)"
)


@desktop.command()
@url_option
@dest_option
@click.option("--force", is_flag=True, help="Reinstall even if this version is installed")
def install(url, dest, force):
    """Install the latest Resgen desktop app, or update it."""
    install_or_explain(url, dest, force, require_installed=False)


@desktop.command()
@url_option
@dest_option
def update(url, dest):
    """Update an installed Resgen desktop app to the latest version."""
    install_or_explain(url, dest, force=False, require_installed=True)
