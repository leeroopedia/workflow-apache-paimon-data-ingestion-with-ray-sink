"""Write a Ray Dataset to a Paimon table via the Ray Sink API.

This module wraps ``table_write.write_ray()`` so callers only need to pass
the Ray Dataset and a few tuning knobs.  The underlying ``PaimonDatasink``
distributes write tasks across Ray workers and commits atomically on
completion.
"""

import logging
from typing import Any, Dict, Optional

import ray.data

logger = logging.getLogger(__name__)


class PaimonRayWriter:
    """Distributed writer for Paimon tables using Ray Data's Datasink API.

    Args:
        table: A Paimon ``Table`` object (from ``catalog.get_table()``).
    """

    def __init__(self, table: Any) -> None:
        self.table = table

    def write(
        self,
        dataset: ray.data.Dataset,
        overwrite: bool = False,
        concurrency: Optional[int] = None,
        num_cpus_per_task: int = 1,
    ) -> None:
        """Write *dataset* into the Paimon table.

        This creates a batch write builder, invokes ``write_ray()`` which
        distributes the write across Ray workers, and commits atomically.

        Args:
            dataset: The Ray Dataset to ingest.
            overwrite: Replace existing data if ``True``; append if ``False``.
            concurrency: Max parallel write tasks.  ``None`` lets Ray decide.
            num_cpus_per_task: CPUs requested per write task.
        """
        write_builder = self.table.new_batch_write_builder()
        table_write = write_builder.new_write()

        ray_remote_args: Dict[str, Any] = {"num_cpus": num_cpus_per_task}

        logger.info(
            "Starting distributed write (overwrite=%s, concurrency=%s, cpus/task=%d)",
            overwrite,
            concurrency,
            num_cpus_per_task,
        )

        try:
            table_write.write_ray(
                dataset,
                overwrite=overwrite,
                concurrency=concurrency,
                ray_remote_args=ray_remote_args,
            )
            logger.info("Write completed and committed successfully")
        finally:
            table_write.close()
