# AI-Powered Transaction Processing Pipeline

This is a backend API for processing raw financial transactions, cleaning data, detecting anomalies, and generating AI-powered summaries using Celery, Redis, PostgreSQL, and Google Gemini API.

## Setup Instructions

1. Clone this repository:
   `git clone <your_github_repo_link>`

2. Add your Google API Key:
   Open `docker-compose.yml` and replace `your_google_api_key_here` with your actual Google Gemini API key.

3. Start the application:
   Run the following single command to start the API, PostgreSQL, Redis, and Celery worker:
   `docker compose up --build`

4. Access the API Documentation:
   Open your browser and navigate to `http://localhost:8000/docs` to test endpoints via Swagger UI.

## Example Curl Requests

**Upload CSV File:**
```bash
curl -X 'POST' \
  'http://localhost:8000/jobs/upload' \
  -H 'accept: application/json' \
  -H 'Content-Type: multipart/form-data' \
  -F 'file=@transactions.csv;type=text/csv'
curl -X 'GET' 'http://localhost:8000/jobs/1/status' -H 'accept: application/json'
curl -X 'GET' 'http://localhost:8000/jobs/1/results' -H 'accept: application/json'
curl -X 'GET' 'http://localhost:8000/jobs' -H 'accept: application/json'
