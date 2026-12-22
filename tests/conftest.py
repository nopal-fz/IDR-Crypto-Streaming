import json
from pathlib import Path

import pytest

FIXTURES = Path(__file__).parent / "fixtures"


@pytest.fixture(scope="session")
def docs():
    return json.loads((FIXTURES / "docs_frames.json").read_text())
