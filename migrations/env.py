from os import environ

from alembic import context
from sqlalchemy import create_engine, inspect
from sqlalchemy.pool import NullPool

from eva_submission.evapro.connection import get_evapro_engine
from eva_submission.evapro.table import metadata
from eva_submission.submission_config import load_config


url = environ.get('EVAPRO_DATABASE_URL')
engine = None
if not url:
    load_config()
    engine = get_evapro_engine()
    url = engine.url

try:
    if context.is_offline_mode():
        context.configure(url=url, target_metadata=metadata, literal_binds=True)
        with context.begin_transaction():
            context.run_migrations()
    else:
        if engine is None:
            engine = create_engine(url, poolclass=NullPool)
        with engine.connect() as connection:
            context.configure(connection=connection, target_metadata=metadata)
            with context.begin_transaction():
                command = getattr(context.config.cmd_opts, 'cmd', None)
                if command and command[0].__name__ == 'upgrade':
                    migration_context = context.get_context()
                    if not migration_context.get_current_heads() and inspect(connection).has_table('dbxref'):
                        raise SystemExit(
                            'EVAPRO tables exist but no Alembic revision is recorded. '
                            'Verify the schema matches V1, then run `alembic stamp v1` before upgrading.'
                        )
                context.run_migrations()
finally:
    if engine is not None:
        engine.dispose()
