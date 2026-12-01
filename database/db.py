from sqlalchemy import create_engine, event
from sqlalchemy.orm import sessionmaker

def make_engine(url):
    engine=create_engine(url, future=True)
    if url.startswith('sqlite'):
        @event.listens_for(engine,'connect')
        def enable_fk(dbapi_connection, _):
            cur=dbapi_connection.cursor(); cur.execute('PRAGMA foreign_keys=ON'); cur.close()
    return engine
