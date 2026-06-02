# Requirements:
1. Python - Runtime language used
2. PIP - Packaging manager used
3. Docker
4. All the required python libraries mentioned in the file: requirements.txt

# How to run without docker in case for only memory based 
1. pip install -r requirements.txt 
2. uvicorn main:app --reload
3. Go to http://127.0.0.1:8000/docs : default Web UI given by fast API for interacting with the APIs

# Run with docker 
1. docker-compose up
2. Go to http://127.0.0.1:8000/docs : default Web UI given by fast API for interacting with the APIs

# APIs Exposed
1. POST /jobs :  Accepts the urls for the XML files to be parsed and output the Job ID
2. GET /jobs/:id : Accepts the jobID and return the status for overall job
3. GET /jobs/:id/tasks : Accepts the jobID and return the status for each url 
4. GET /articles : Retrieve the information extracted from the ran jobs and saved into the DB

# Acrhitectural discuss points
1. Design Decision and Trade-offs: Concurrency Model Chosen with Queue: 
    - The application is primarily I/O bound. Waiting on server to return the XML text and write into Postgres, using an asynchronous model allows a single Python process/thread to efficiently handle the process.
    - FastAPI’s native BackgroundTasks hands off the orchestration loop to Python’s background event loop immediately upon a POST /jobs request, allowing the API to return a 202 ACCEPTED status code instantly. This achieves asynchronous task delegation and parallel worker execution with zero third-party infrastructure dependencies.
    - For the base scale went with a single client server communication, id there is a possibility for multi client use cases, it can be extended to that 
    - Logging: Structured-like JSON-formatted logging via Python's standard logging module for the XMLParser library function calls, network calls and the retries, the system's output becomes directly consumable by enterprise log aggregators making dashboards easy to be implemented atop.

2. How this breaks at 10x scale (1000 URLs) and 100x scale: 
    a. DB Connection Bottleneck: Fixed threadpool, when the scale would increase tasks will begin blocking each other while waiting for an available database socket
    b. Network Hogging: Splitting 1,000 concurrent network tasks without a rate-limiter means your host machine will try to open 1000+ outbound connections which will likely trigger socket exhaustion.
    c. Memory Exhaustion: At 100x scale, the container will rapidly deplete its allocated memory, triggering the Linux kernel's Out-Of-Memory (OOM) killer to forcibly terminate your entire Python application. 