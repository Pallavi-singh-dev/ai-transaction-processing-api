from pydantic import BaseModel
from typing import List, Optional, Dict, Any
from datetime import datetime

class JobBase(BaseModel):
    filename: str

class JobCreate(JobBase):
    pass

class JobResponse(JobBase):
    id: int
    status: str
    row_count_raw: int
    row_count_clean: int
    created_at: datetime
    completed_at: Optional[datetime] = None
    error_message: Optional[str] = None

    class Config:
        from_attributes = True

class JobSummaryResponse(BaseModel):
    total_spend_inr: float
    total_spend_usd: float
    top_merchants: Dict[str, Any]
    anomaly_count: int
    narrative: Optional[str] = None
    risk_level: Optional[str] = None

    class Config:
        from_attributes = True

class JobStatusResponse(BaseModel):
    job: JobResponse
    summary: Optional[JobSummaryResponse] = None

class TransactionResponse(BaseModel):
    id: int
    job_id: int
    txn_id: str
    date: datetime
    merchant: str
    amount: float
    currency: str
    status: str
    category: str
    account_id: str
    notes: Optional[str] = None
    is_anomaly: bool
    anomaly_reason: Optional[str] = None
    llm_category: Optional[str] = None
    llm_raw_response: Optional[str] = None
    llm_failed: bool

    class Config:
        from_attributes = True

class JobResultsResponse(BaseModel):
    job: JobResponse
    summary: Optional[JobSummaryResponse] = None
    transactions: List[TransactionResponse] = []
