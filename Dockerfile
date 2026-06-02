# Use an official, lightweight Python runtime
FROM python:3.11-slim

# Set the working directory inside the container
WORKDIR /app

# Copy the requirements file first to take advantage of Docker caching layers
COPY requirements.txt .

# Install all the python dependencies inside the container
RUN pip install --no-cache-dir -r requirements.txt

# Copy your actual application code files into the container
COPY main.py database.py models.py .

# Expose the port Uvicorn will run on
EXPOSE 8000

# Start the application using Uvicorn
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]