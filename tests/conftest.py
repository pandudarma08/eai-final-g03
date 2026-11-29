import importlib.util
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


def load_database(module_name, relative_path):
    spec = importlib.util.spec_from_file_location(
        module_name,
        ROOT / relative_path,
    )

    if spec is None or spec.loader is None:
        raise ImportError(f"Gagal memuat {relative_path}")

    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def app_a_db(tmp_path):
    module = load_database(
        "app_a_database_test",
        "app-a/src/database.py",
    )
    module.DB_PATH = tmp_path / "app-a.db"
    module.init_db()
    return module


@pytest.fixture
def app_b_db(tmp_path):
    module = load_database(
        "app_b_database_test",
        "app-b/src/database.py",
    )
    module.DB_PATH = tmp_path / "app-b.db"
    module.init_db()
    return module
