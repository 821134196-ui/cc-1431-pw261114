"""Pointwise delivery executor.

A local configuration deployment / rollback executor for two environments
(test and staging) that share the same template bundle and use similar
instance names.  Every operation, step and receipt is persisted together
with the environment identity it belongs to, and compensation is always
scoped from the persisted identity -- never from a name match or the
caller's ambient context.

Public entry points:

* :class:`delivery_executor.executor.Executor` -- deploy / rollback engine
* :class:`delivery_executor.backup.BackupService` -- old-backup restore
* :class:`delivery_executor.receipts.ReceiptIngester` -- late receipt intake
* :mod:`delivery_executor.queues` -- shared vs per-environment queues
* :mod:`delivery_executor.benchmark` -- recovery-cost benchmark
* ``python -m delivery_executor.cli`` -- command line interface
"""

__version__ = "1.0.0"
