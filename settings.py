"""Configuration for the five read-only MongoDB listeners."""
from dataclasses import dataclass, field
from getpass import getpass
import hashlib
import math
import os
from pathlib import Path
from urllib.parse import urlsplit

from dotenv import dotenv_values, set_key

ROOT = Path(__file__).resolve().parent
TEST_TAB = "209 Monitor TEST"
SLOTS = tuple(range(1, 6))


class ConfigError(Exception):
    pass


@dataclass(frozen=True)
class Server:
    name: str
    uri: str = field(repr=False)
    database: str = "HotelRates_Live"
    collection: str = "Input"

    @property
    def number(self):
        return int(self.name.removeprefix("SERVER"))

    @property
    def identity(self):
        # Bind checkpoints to an endpoint + namespace, not its password or options.
        if not self.uri.startswith(("mongodb://", "mongodb+srv://")):
            raise ConfigError(f"{self.name} needs a mongodb:// or mongodb+srv:// URI.")
        host = urlsplit(self.uri).netloc.rsplit("@", 1)[-1].lower()
        if not host:
            raise ConfigError(f"Missing host for {self.name}.")
        if ":" not in host and "," not in host and self.uri.startswith("mongodb://"):
            host += ":27017"
        return digest(host, self.database, self.collection)


def digest(*values):
    return hashlib.sha256("\0".join(values).encode()).hexdigest()


def read_settings():
    return {**dotenv_values(ROOT / ".env", interpolate=False), **os.environ}


def servers(settings, live=False):
    result, missing, seen = [], [], set()
    for slot in SLOTS:
        name = f"SERVER{slot}"
        uri = (settings.get(name + "_MONGO_URI") or "").strip()
        if not uri:
            missing.append(name)
            continue
        server = Server(name, uri, settings.get(name + "_MONGO_DATABASE") or "HotelRates_Live",
                        settings.get(name + "_MONGO_COLLECTION") or "Input")
        endpoint = server.identity
        if endpoint in seen:
            raise ConfigError(f"{name} duplicates another server and collection. Check the labels.")
        seen.add(endpoint)
        result.append(server)
    if not result or live and missing:
        raise ConfigError(f"Missing {', '.join(missing)}. Run ./run.sh configure.")
    return result, missing


def seconds(settings, key, default, minimum, maximum):
    try:
        value = float(settings.get(key) or default)
    except ValueError:
        value = math.nan
    if not minimum <= value <= maximum:
        raise ConfigError(f"{key} must be between {minimum} and {maximum} seconds.")
    return value


def sheet_settings(settings, test):
    tab = (settings.get("GOOGLE_WORKSHEET") or "209 Monitor").strip()
    if not tab or tab.casefold() == TEST_TAB.casefold():
        raise ConfigError("Use a different live tab from the test tab.")
    sheet_id = (settings.get("GOOGLE_SHEET_ID") or "").strip()
    path = ROOT / (settings.get("GOOGLE_SERVICE_ACCOUNT_FILE") or "google_service_account.json")
    if not sheet_id or not path.is_file():
        raise ConfigError("Check GOOGLE_SHEET_ID and GOOGLE_SERVICE_ACCOUNT_FILE in .env.")
    return sheet_id, TEST_TAB if test else tab, path


def configure():
    """Prompt for missing connections without echoing or logging them."""
    path = ROOT / ".env"
    if not path.exists():
        path.write_bytes((ROOT / ".env.example").read_bytes())
    path.chmod(0o600)
    cfg = read_settings()
    for n in SLOTS:
        key = f"SERVER{n}_MONGO_URI"
        state = "configured, Enter keeps it" if cfg.get(key) else "empty, Enter skips"
        value = getpass(f"SERVER{n} MongoDB URI ({state}): ").strip()
        if value:
            cfg[key] = value
            servers(cfg)
            set_key(str(path), key, value)
    if not cfg.get("GOOGLE_SHEET_ID"):
        value = input("Google spreadsheet ID (Enter skips): ").strip()
        if value:
            set_key(str(path), "GOOGLE_SHEET_ID", value)
    configured, missing = servers(cfg)
    print("Configured", ", ".join(s.name for s in configured))
    if missing:
        print("Still missing", ", ".join(missing))
    print("Check the service account path in .env before using Google Sheets.")
