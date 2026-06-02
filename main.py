import asyncio
import time
import uuid
import logging
from typing import List, Dict, Any
from fastapi import FastAPI, BackgroundTasks, HTTPException, status, Depends
from pydantic import BaseModel, HttpUrl
import httpx
import feedparser
from contextlib import asynccontextmanager
from typing import Optional

# Database configuration imports
from database import engine, Base, AsyncSessionLocal, get_db
from models import ArticleModel
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.future import select

# Setup structured-like logging
logging.basicConfig(level=logging.INFO, format='{"timestamp": "%(asctime)s", "loglevel": "%(levelname)s", %(message)s}')
logger = logging.getLogger(__name__)

# Setup Database connection via Application Lifespan
@asynccontextmanager
async def lifespan(app: FastAPI):
    # 1. Wait patiently for the Postgres container engine to finish booting up internally
    from database import verify_database_connection_with_retry
    await verify_database_connection_with_retry(max_retries=5, delay=3.0)
    
    # 2. Once verified, safe migration execution proceeds
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    yield

app = FastAPI(title="Concurrent XML Parsing Pipeline", lifespan=lifespan)

# Global In-Memory Datastore for Tracking Jobs and Tasks
JOBS_DB: Dict[str, Dict[str, Any]] = {}
TASKS_DB: Dict[str, List[Dict[str, Any]]] = {}

# Pydantic Schemas for Input Validation
class JobPayload(BaseModel):
    urls: List[HttpUrl]

# --- Core Pipeline Worker Logic ---

async def fetch_and_parse_url(job_id: str, url: str, client: httpx.AsyncClient):
    """
    Worker task: Fetches a single XML feed with backoff retries,
    parses it, and updates its tracking state.
    """
    # Initialize task state
    task_entry = {
        "url": url,
        "status": "IN_PROGRESS",
        "error": None,
        "records_extracted": 0
    }
    TASKS_DB[job_id].append(task_entry)
    
    logger.info(f'"job_id": "{job_id}", "event": "URL fetch started", "url": "{url}"')
    
    max_attempts = 3
    delay = 1.0  # Initial backoff delay in seconds
    response_text = None
    success = False

    for attempt in range(1, max_attempts + 1):
        try:
            response = await client.get(url, timeout=10.0)
            
            # 404s should fail immediately without retry according to spec
            if response.status_code == 404:
                task_entry["status"] = "FAILED"
                task_entry["error"] = "HTTP 404 Not Found"
                logger.error(f'"job_id": "{job_id}", "event": "fetch failed", "url": "{url}", "error": "404 Not Found"')
                return
                
            response.raise_for_status()
            response_text = response.text
            success = True
            break # Success! Break out of retry loop
            
        except (httpx.ConnectError, httpx.TimeoutException, httpx.RemoteProtocolError) as e:
            logger.warning(f'"job_id": "{job_id}", "event": "network error, retrying", "url": "{url}", "attempt": {attempt}, "error": "{type(e).__name__}"')
            if attempt < max_attempts:
                await asyncio.sleep(delay)
                delay *= 2 # Exponential backoff
            else:
                task_entry["status"] = "FAILED"
                task_entry["error"] = f"Network error after {max_attempts} attempts: {str(e)}"
                logger.error(f'"job_id": "{job_id}", "event": "fetch failed", "url": "{url}", "error": "Max retries reached"')
                return
        except Exception as e:
            task_entry["status"] = "FAILED"
            task_entry["error"] = f"Fatal client error: {str(e)}"
            logger.error(f'"job_id": "{job_id}", "event": "fetch failed", "url": "{url}", "error": "{str(e)}"')
            return

    if not success or not response_text:
        return

    # Parsing & Database Persistence Phase
    try:
        feed = feedparser.parse(response_text)
        
        if feed.bozo:
            if not feed.entries:
                raise Exception(f"Malformed XML syntax error: {feed.bozo_exception}")

        records = []
        
        # Open an explicit asynchronous session for database persistence
        async with AsyncSessionLocal() as db:
            for entry in feed.entries:
                record = {
                    "title": entry.get("title", "No Title"),
                    "link": entry.get("link", "No Link"),
                    "published": entry.get("published", entry.get("updated", "No Date")),
                    "author": entry.get("author", "Unknown"),
                    "summary": entry.get("summary", "No Summary")
                }
                records.append(record)

                db_article = ArticleModel(
                    job_id=job_id,
                    title=record["title"],
                    link=record["link"],
                    published=record["published"],
                    author=record["author"],
                    summary=record["summary"]
                )
                db.add(db_article)

            # Atomically save all the extracted elements to PostgreSQL
            await db.commit()
            
        # Update specific task logging metrics
        task_entry["status"] = "COMPLETED"
        task_entry["records_extracted"] = len(records)
        logger.info(f'"job_id": "{job_id}", "event": "records persisted", "url": "{url}", "count": {len(records)}')
        
    except Exception as e:
        task_entry["status"] = "FAILED"
        task_entry["error"] = f"Parse failed: {str(e)}"
        logger.error(f'"job_id": "{job_id}", "event": "parse failed", "url": "{url}", "error": "{str(e)}"')

async def background_pipeline_orchestrator(job_id: str, urls: List[str]):
    """
    Orchestrates the asynchronous workers concurrently across all supplied URLs.
    """
    JOBS_DB[job_id]["status"] = "IN_PROGRESS"
    start_time = time.time()
    
    async with httpx.AsyncClient() as client:
        tasks = [fetch_and_parse_url(job_id, url, client) for url in urls]
        await asyncio.gather(*tasks)
        
    tasks_results = TASKS_DB[job_id]
    completed = sum(1 for t in tasks_results if t["status"] == "COMPLETED")
    failed = sum(1 for t in tasks_results if t["status"] == "FAILED")
    
    JOBS_DB[job_id].update({
        "status": "COMPLETED" if failed == 0 else "FAILED" if completed == 0 else "PARTIAL_SUCCESS",
        "completed": completed,
        "failed": failed,
        "in-progress": 0,
        "pending": 0,
        "elapsed_time": f"{round(time.time() - start_time, 2)}s"
    })
    logger.info(f'"job_id": "{job_id}", "event": "job pipeline complete", "elapsed": "{JOBS_DB[job_id]["elapsed_time"]}"')


# --- API Endpoints ---

@app.post("/jobs", status_code=status.HTTP_202_ACCEPTED)
async def start_job(payload: JobPayload, background_tasks: BackgroundTasks):
    job_id = str(uuid.uuid4())
    url_strings = [str(url) for url in payload.urls]
    
    JOBS_DB[job_id] = {
        "total_urls": len(url_strings),
        "completed": 0,
        "failed": 0,
        "in-progress": len(url_strings),
        "pending": 0,
        "elapsed_time": "0s",
        "status": "PENDING"
    }
    TASKS_DB[job_id] = []
    
    background_tasks.add_task(background_pipeline_orchestrator, job_id, url_strings)
    return {"job_id": job_id}

@app.get("/jobs/{job_id}")
async def get_job_status(job_id: str):
    if job_id not in JOBS_DB:
        raise HTTPException(status_code=404, detail="Job execution ID context not found")
    return JOBS_DB[job_id]

@app.get("/jobs/{job_id}/tasks")
async def get_job_tasks(job_id: str):
    if job_id not in TASKS_DB:
        raise HTTPException(status_code=404, detail="Task context records for Job execution ID not found")
    return TASKS_DB[job_id]

@app.get("/articles", status_code=status.HTTP_200_OK)
async def get_all_extracted_articles(
    job_id: Optional[str] = None, 
    db: AsyncSession = Depends(get_db)
):
    """
    Retrieves extracted article records from PostgreSQL.
    Can be filtered by a specific job_id using query parameters: /articles?job_id=UUID
    """
    # 1. Start with a base select query
    query = select(ArticleModel)
    
    # 2. If a job_id parameter is supplied in the URL, filter by it
    if job_id:
        query = query.where(ArticleModel.job_id == job_id)
        logger.info(f'"event": "Fetching articles filtered by job", "job_id": "{job_id}"')
    else:
        logger.info('"event": "Fetching all articles globally"')

    # 3. Execute the statement asynchronously
    result = await db.execute(query)
    articles = result.scalars().all()
    
    return {
        "filter_applied_job_id": job_id,
        "total_records_returned": len(articles),
        "articles": articles
    }