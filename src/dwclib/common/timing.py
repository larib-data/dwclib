"""Opt-in phase timings for the read_* pipelines.

Timings are logged at DEBUG level on the ``dwclib.timing`` logger, one line per
phase. Enable them with::

    import logging
    logging.basicConfig(format="%(message)s")
    logging.getLogger("dwclib.timing").setLevel(logging.DEBUG)
"""

import logging
import time
from collections.abc import Generator
from contextlib import contextmanager

logger = logging.getLogger("dwclib.timing")


@contextmanager
def phase(name: str, **fields) -> Generator[dict]:
    """Time the enclosed block and log it as ``name``.

    Yields a dict the block can fill with counts (rows, bytes...) that are
    appended to the log line.
    """
    if not logger.isEnabledFor(logging.DEBUG):
        yield fields
        return
    start = time.perf_counter()
    try:
        yield fields
    finally:
        elapsed = time.perf_counter() - start
        extra = " ".join(f"{k}={v}" for k, v in fields.items())
        logger.debug("%-26s %8.3f s  %s", name, elapsed, extra)
