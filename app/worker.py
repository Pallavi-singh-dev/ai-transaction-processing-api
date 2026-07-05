import os
import json
import time
from datetime import datetime
import pandas as pd
from celery import Celery
import google.generativeai as genai
from sqlalchemy import func

from app.database import SessionLocal
from app import models

CELERY_BROKER_URL = os.getenv("CELERY_BROKER_URL", "redis://redis:6379/0")
CELERY_RESULT_BACKEND = os.getenv("CELERY_RESULT_BACKEND", "redis://redis:6379/0")

celery_app = Celery(
    "app.worker",
    broker=CELERY_BROKER_URL,
    backend=CELERY_RESULT_BACKEND
)

# Configure Gemini
genai.configure(api_key=os.getenv("GEMINI_API_KEY"))

def call_llm_with_retry(prompt, model, retries=3):
    for attempt in range(retries):
        try:
            response = model.generate_content(prompt)
            # Remove possible markdown formatting if LLM wraps JSON in ```json ... ```
            text = response.text.strip()
            if text.startswith('```json'):
                text = text[7:]
            if text.startswith('```'):
                text = text[3:]
            if text.endswith('```'):
                text = text[:-3]
            return text.strip()
        except Exception as e:
            if attempt == retries - 1:
                raise e
            time.sleep(2 ** attempt)

@celery_app.task(name="process_transaction_file")
def process_transaction_file(job_id: int, file_path: str):
    db = SessionLocal()
    try:
        # Update Job to processing
        job = db.query(models.Job).filter(models.Job.id == job_id).first()
        if not job:
            return {"error": "Job not found"}
        
        job.status = "processing"
        db.commit()

        # Read CSV
        df = pd.read_csv(file_path)
        row_count_raw = len(df)
        job.row_count_raw = row_count_raw

        # 1. Normalize dates
        df['date'] = pd.to_datetime(df['date'], format='mixed')

        # 2. Strip currency symbols and convert to numeric
        if df['amount'].dtype == object:
            df['amount'] = df['amount'].astype(str).str.replace(r'[\$,]', '', regex=True)
        df['amount'] = pd.to_numeric(df['amount'], errors='coerce').fillna(0.0)

        # 3. Uppercase all status values
        if 'status' in df.columns:
            df['status'] = df['status'].astype(str).str.upper()

        # 4. Fill missing category fields
        if 'category' in df.columns:
            df['category'] = df['category'].fillna('Uncategorised')
        else:
            df['category'] = 'Uncategorised'

        # 5. Remove exact duplicates
        df = df.drop_duplicates()
        row_count_clean = len(df)
        job.row_count_clean = row_count_clean
        
        # Anomaly Detection Rules
        df['median_amount'] = df.groupby('account_id')['amount'].transform('median')
        df['anomaly_1'] = df['amount'] > (3 * df['median_amount'])

        domestic_brands = ['swiggy', 'ola', 'irctc']
        if 'currency' in df.columns and 'merchant' in df.columns:
            df['anomaly_2'] = (df['currency'].astype(str).str.upper() == 'USD') & \
                              (df['merchant'].astype(str).str.lower().isin(domestic_brands))
        else:
            df['anomaly_2'] = False

        df['is_anomaly'] = df['anomaly_1'] | df['anomaly_2']

        def get_anomaly_reason(row):
            reasons = []
            if row['anomaly_1']:
                reasons.append("Amount exceeds 3x account median")
            if row['anomaly_2']:
                reasons.append("USD transaction for domestic brand")
            return " | ".join(reasons) if reasons else None

        df['anomaly_reason'] = df.apply(get_anomaly_reason, axis=1)

        # Iteratively save to DB
        transactions_to_insert = []
        for _, row in df.iterrows():
            txn = models.Transaction(
                job_id=job_id,
                txn_id=str(row.get('txn_id', '')),
                date=row['date'],
                merchant=str(row.get('merchant', '')),
                amount=float(row['amount']),
                currency=str(row.get('currency', '')) if pd.notna(row.get('currency')) else "",
                status=str(row.get('status', '')),
                category=str(row.get('category', '')),
                account_id=str(row.get('account_id', '')),
                notes=str(row.get('notes', '')) if pd.notna(row.get('notes')) else None,
                is_anomaly=bool(row['is_anomaly']),
                anomaly_reason=row['anomaly_reason']
            )
            transactions_to_insert.append(txn)
        
        db.bulk_save_objects(transactions_to_insert)
        db.commit()

        # ==========================================
        # LLM PROCESSING - BATCH CATEGORIZATION
        # ==========================================
        model = genai.GenerativeModel('gemini-2.5-flash')
        
        uncategorised_txns = db.query(models.Transaction).filter(
            models.Transaction.job_id == job_id, 
            models.Transaction.category == 'Uncategorised'
        ).all()

        BATCH_SIZE = 20
        for i in range(0, len(uncategorised_txns), BATCH_SIZE):
            batch = uncategorised_txns[i:i+BATCH_SIZE]
            
            txns_data = [{"id": t.id, "merchant": t.merchant, "amount": t.amount, "notes": t.notes} for t in batch]
            prompt = f"""
            Categorize the following transactions. 
            Allowed categories: Food, Shopping, Travel, Transport, Utilities, Cash Withdrawal, Entertainment, Other.
            Return ONLY a valid JSON array of objects with 'id' (int) and 'category' (string). Do not return markdown formatting.
            Transactions:
            {json.dumps(txns_data)}
            """
            
            try:
                response_text = call_llm_with_retry(prompt, model, retries=3)
                predictions = json.loads(response_text)
                pred_dict = {p['id']: p['category'] for p in predictions}
                
                for t in batch:
                    if t.id in pred_dict:
                        t.llm_category = pred_dict[t.id]
                        t.llm_raw_response = response_text
            except Exception as e:
                for t in batch:
                    t.llm_failed = True
                    t.llm_raw_response = str(e)
                    
        db.commit()

        # ==========================================
        # LLM PROCESSING - FINAL NARRATIVE SUMMARY
        # ==========================================
        total_inr = db.query(func.sum(models.Transaction.amount)).filter(
            models.Transaction.job_id == job_id, models.Transaction.currency.ilike('INR')
        ).scalar() or 0.0
        
        total_usd = db.query(func.sum(models.Transaction.amount)).filter(
            models.Transaction.job_id == job_id, models.Transaction.currency.ilike('USD')
        ).scalar() or 0.0

        merchant_counts = db.query(
            models.Transaction.merchant, func.count(models.Transaction.id)
        ).filter(models.Transaction.job_id == job_id).group_by(models.Transaction.merchant)\
         .order_by(func.count(models.Transaction.id).desc()).limit(3).all()

        top_merchants_dict = {m[0]: m[1] for m in merchant_counts}

        anomaly_count = db.query(func.count(models.Transaction.id)).filter(
            models.Transaction.job_id == job_id, models.Transaction.is_anomaly == True
        ).scalar() or 0

        summary_prompt = f"""
        Generate a spending summary based on this aggregated data.
        Total INR: {total_inr}
        Total USD: {total_usd}
        Top 3 Merchants (by transaction count): {json.dumps(top_merchants_dict)}
        Anomaly Count: {anomaly_count}

        Output ONLY valid JSON with no markdown wrapping, matching this exact structure:
        {{
            "total_spend_inr": float,
            "total_spend_usd": float,
            "top_merchants": dict,
            "anomaly_count": int,
            "narrative": "A 2-3 sentence spending narrative.",
            "risk_level": "low" | "medium" | "high"
        }}
        """

        try:
            summary_response = call_llm_with_retry(summary_prompt, model, retries=3)
            summary_data = json.loads(summary_response)
        except Exception as e:
            summary_data = {
                "total_spend_inr": total_inr,
                "total_spend_usd": total_usd,
                "top_merchants": top_merchants_dict,
                "anomaly_count": anomaly_count,
                "narrative": f"Failed to generate narrative due to LLM error: {str(e)}",
                "risk_level": "unknown"
            }

        job_summary = models.JobSummary(
            job_id=job_id,
            total_spend_inr=summary_data.get("total_spend_inr", total_inr),
            total_spend_usd=summary_data.get("total_spend_usd", total_usd),
            top_merchants=summary_data.get("top_merchants", top_merchants_dict),
            anomaly_count=summary_data.get("anomaly_count", anomaly_count),
            narrative=summary_data.get("narrative", ""),
            risk_level=summary_data.get("risk_level", "unknown")
        )
        db.add(job_summary)

        job.status = "completed"
        job.completed_at = datetime.utcnow()
        db.commit()

        return {"job_id": job_id, "status": "completed"}
        
    except Exception as e:
        db.rollback()
        job = db.query(models.Job).filter(models.Job.id == job_id).first()
        if job:
            job.status = "failed"
            job.error_message = str(e)
            job.completed_at = datetime.utcnow()
            db.commit()
        raise e
    finally:
        db.close()
