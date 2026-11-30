"""Kafka canonical writes stay disabled until every source record is proven.

Offsets are not evidence that records were read or filtered correctly. This
prototype must not write revisions, advance checkpoints, or modify T_x.
"""


class KafkaConflict(ValueError):
    """Reserved legacy error; no Kafka batch is currently accepted."""


class UnsafeKafkaBatch(ValueError):
    """Kafka ingestion lacks proof of complete source-record processing."""


class KafkaWriter:
    """Disabled public writer; it performs no database operations."""

    def __init__(self, db):
        self.db = db

    def apply(self, wiki, rows, *, cluster_id, topic, partition, start_offset, end_offset):
        raise UnsafeKafkaBatch("Kafka record proof is unavailable; publication is disabled")
