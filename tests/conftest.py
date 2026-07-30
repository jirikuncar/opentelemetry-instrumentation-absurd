from __future__ import annotations

import pytest


@pytest.fixture
def anyio_backend() -> str:
    """Run the `@pytest.mark.anyio` tests on asyncio only (no trio dependency)."""
    return 'asyncio'
