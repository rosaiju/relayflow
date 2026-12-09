"""python -m relayflow.worker"""

from __future__ import annotations

import logging
import sys

from relayflow.config import get_settings
from relayflow.db import make_engine
from relayflow.worker.main import ResourceBusy, Worker, install_signal_handlers


def main() -> int:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s [%(threadName)s] %(message)s"
    )
    settings = get_settings()
    engine = make_engine(settings.database_url, pool_size=settings.worker_concurrency + 3)
    worker = Worker(settings, engine)
    install_signal_handlers(worker)
    try:
        worker.run()
    except ResourceBusy as exc:
        logging.getLogger("relayflow.worker").error("%s; not starting", exc)
        engine.dispose()
        return 3
    engine.dispose()
    return 0


if __name__ == "__main__":
    sys.exit(main())
