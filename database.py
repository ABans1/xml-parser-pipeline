import asyncio
import logging
from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker, AsyncSession
from sqlalchemy.orm import DeclarativeBase
from sqlalchemy.future import select
from typing import AsyncGenerator

logger = logging.getLogger(__name__)

DATABASE_URL = "postgresql+asyncpg://postgres:postgres@db:5432/pipeline_db"

engine = create_async_engine(
    DATABASE_URL,
    pool_size=20,
    max_overflow=10
)

AsyncSessionLocal = async_sessionmaker(
    bind=engine, 
    class_=AsyncSession, 
    expire_on_commit=False
)

class Base(DeclarativeBase):
    pass

async def get_db() -> AsyncGenerator[AsyncSession, None]:
    async with AsyncSessionLocal() as session:
        yield session

# --- ADD THIS HELPER FUNCTION TO WAIT FOR POSTGRES ---
async def verify_database_connection_with_retry(max_retries: int = 5, delay: float = 2.0):
    """
    Polls the PostgreSQL port to ensure it is fully initialized 
    before allowing the application startup lifespan to proceed.
    """
    for attempt in range(1, max_retries + 1):
        try:
            # Attempt to execute a basic structural test query
            async with AsyncSessionLocal() as session:
                await session.execute(select(1))
            logger.info('"event": "Database connection verified successfully"')
            return True
        except Exception as e:
            logger.warning(
                f'"event": "Database connection verification failed, retrying", '
                f'"attempt": {attempt}/{max_retries}, "error": "{type(e).__name__}"'
            )
            await asyncio.sleep(delay)
    
    raise RuntimeError("Could not connect to PostgreSQL after multiple retry verification attempts.")