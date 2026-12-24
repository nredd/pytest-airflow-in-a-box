# Troubleshooting

## `MissingGreenlet` traceback at exit

With Airflow 3.4.1 and SQLAlchemy 2.1, a traceback like this can print after the pytest
summary (abridged):

```text
[error    ] Exception closing connection <AdaptedConnection <Connection(...)>> [sqlalchemy.pool.impl.AsyncAdaptedQueuePool]
Traceback (most recent call last):
  ...
sqlalchemy.exc.MissingGreenlet: greenlet_spawn has not been called; can't call await_() here. Was IO attempted in an unexpected place?
```

The cause is upstream, not this plugin: Airflow's `atexit` hook (`airflow.settings.dispose_orm`)
disposes the async engine synchronously, so a connection still pooled from an
`airflow.settings.AsyncSession` cannot be closed cleanly. A plain Python script without pytest
prints the same traceback. Test results and the exit code are unaffected.

To silence it in your own async code, close the pooled connections on the event loop that
opened them:

```python
from airflow import settings


async def main() -> None:
    async with settings.AsyncSession() as session:
        ...
    await settings.dispose_async_engine()
```
