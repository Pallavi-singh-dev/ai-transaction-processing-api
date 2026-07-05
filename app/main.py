import os
import shutil
from typing import List, Optional
from fastapi import FastAPI, Depends, UploadFile, File, HTTPException
from sqlalchemy.orm import Session

from app.database import engine, get_db
from app import models, schemas

from app.worker import process_transaction_file

# Create all tables in the database
models.Base.metadata.create_all(bind=engine)

app = FastAPI(title="AI-Powered Transaction Processing Pipeline")

UPLOAD_DIR = "uploads"
os.makedirs(UPLOAD_DIR, exist_ok=True)

@app.get("/health")
def health_check():
    return {"status": "ok", "message": "FastAPI is running!"}

@app.post("/jobs/upload")
def upload_csv(file: UploadFile = File(...), db: Session = Depends(get_db)):
    if not file.filename.endswith('.csv'):
        raise HTTPException(status_code=400, detail="Only CSV files are allowed.")
    
    # 1. Create a pending Job record in the DB
    new_job = models.Job(filename=file.filename, status="pending")
    db.add(new_job)
    db.commit()
    db.refresh(new_job)
    
    # 2. Save the uploaded file temporarily
    file_path = os.path.join(UPLOAD_DIR, f"{new_job.id}_{file.filename}")
    with open(file_path, "wb") as buffer:
        shutil.copyfileobj(file.file, buffer)
        
    # 3. Enqueue the Celery task with the job_id and file_path
    process_transaction_file.delay(new_job.id, file_path)
    
    # 4. Immediately return the job_id
    return {"job_id": new_job.id, "message": "File uploaded and processing started."}

@app.get("/jobs/{job_id}/status", response_model=schemas.JobStatusResponse)
def get_job_status(job_id: int, db: Session = Depends(get_db)):
    job = db.query(models.Job).filter(models.Job.id == job_id).first()
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
        
    summary = db.query(models.JobSummary).filter(models.JobSummary.job_id == job_id).first()
    
    return {"job": job, "summary": summary}

@app.get("/jobs/{job_id}/results", response_model=schemas.JobResultsResponse)
def get_job_results(job_id: int, db: Session = Depends(get_db)):
    job = db.query(models.Job).filter(models.Job.id == job_id).first()
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
        
    summary = db.query(models.JobSummary).filter(models.JobSummary.job_id == job_id).first()
    transactions = db.query(models.Transaction).filter(models.Transaction.job_id == job_id).all()
    
    return {"job": job, "summary": summary, "transactions": transactions}

@app.get("/jobs", response_model=List[schemas.JobResponse])
def list_jobs(status: Optional[str] = None, db: Session = Depends(get_db)):
    query = db.query(models.Job)
    if status:
        query = query.filter(models.Job.status == status)
    return query.order_by(models.Job.created_at.desc()).all()
