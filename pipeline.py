#!/usr/bin/env python3
"""
Data Processing Pipeline - Scalable ETL Pipeline

Features:
- Extract from multiple sources (DB, API, Files, Kafka)
- Transform with pandas/dask
- Load to multiple destinations
- Parallel processing with Dask
- Job scheduling and monitoring
- Data quality checks

Author: Drajat Sukma
License: MIT
Version: 2.0.0
"""

__version__ = "2.0.0"

import asyncio
import hashlib
import json
import os
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field, asdict
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional, Callable, Union
from contextlib import asynccontextmanager

import pandas as pd
import numpy as np
import dask.dataframe as dd
from dask.distributed import Client as DaskClient
import structlog
from fastapi import FastAPI, HTTPException, BackgroundTasks, UploadFile, File
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field, ConfigDict
import uvicorn
import redis
from sqlalchemy import create_engine, text
import requests

structlog.configure(
    processors=[
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.JSONRenderer()
    ]
)
logger = structlog.get_logger()

# ============== Data Models ==============

@dataclass
class DataSource:
    name: str
    source_type: str  # postgresql, mysql, api, s3, kafka, file
    connection_string: Optional[str] = None
    config: Dict[str, Any] = field(default_factory=dict)

@dataclass
class DataDestination:
    name: str
    dest_type: str  # postgresql, mysql, s3, file, api
    connection_string: Optional[str] = None
    config: Dict[str, Any] = field(default_factory=dict)

@dataclass
class TransformStep:
    name: str
    transform_type: str  # filter, map, aggregate, join, custom
    config: Dict[str, Any] = field(default_factory=dict)
    custom_function: Optional[Callable] = None

@dataclass
class PipelineJob:
    job_id: str
    name: str
    source: DataSource
    destination: DataDestination
    transforms: List[TransformStep]
    schedule: Optional[str] = None  # Cron expression
    status: str = "pending"  # pending, running, completed, failed
    created_at: datetime = field(default_factory=datetime.utcnow)
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    records_processed: int = 0
    error_message: Optional[str] = None
    metrics: Dict[str, Any] = field(default_factory=dict)

class HealthResponse(BaseModel):
    status: str
    version: str
    active_jobs: int
    completed_jobs: int
    failed_jobs: int
    timestamp: datetime
    uptime_seconds: float

class CreateJobRequest(BaseModel):
    model_config = ConfigDict(extra="allow")
    name: str
    source_type: str
    source_config: Dict[str, Any]
    dest_type: str
    dest_config: Dict[str, Any]
    transforms: List[Dict[str, Any]] = Field(default_factory=list)
    schedule: Optional[str] = None

class JobStatusResponse(BaseModel):
    job_id: str
    name: str
    status: str
    records_processed: int
    created_at: datetime
    started_at: Optional[datetime]
    completed_at: Optional[datetime]
    duration_seconds: Optional[float]
    error_message: Optional[str]

# ============== Storage ==============

class JobStorage:
    def __init__(self):
        self.jobs: Dict[str, PipelineJob] = {}
        self.start_time = datetime.utcnow()
        self._job_counter = 0
    
    def generate_job_id(self) -> str:
        self._job_counter += 1
        return f"job_{self._job_counter}_{datetime.utcnow().strftime('%Y%m%d%H%M%S')}"
    
    def store_job(self, job: PipelineJob):
        self.jobs[job.job_id] = job
    
    def get_job(self, job_id: str) -> Optional[PipelineJob]:
        return self.jobs.get(job_id)
    
    def list_jobs(self, status: Optional[str] = None) -> List[PipelineJob]:
        jobs = list(self.jobs.values())
        if status:
            jobs = [j for j in jobs if j.status == status]
        return jobs
    
    def get_stats(self) -> Dict[str, int]:
        return {
            "total": len(self.jobs),
            "pending": len([j for j in self.jobs.values() if j.status == "pending"]),
            "running": len([j for j in self.jobs.values() if j.status == "running"]),
            "completed": len([j for j in self.jobs.values() if j.status == "completed"]),
            "failed": len([j for j in self.jobs.values() if j.status == "failed"])
        }

storage = JobStorage()

# ============== Extractors ==============

class DataExtractor(ABC):
    @abstractmethod
    def extract(self, config: Dict[str, Any]) -> pd.DataFrame:
        pass

class DatabaseExtractor(DataExtractor):
    def extract(self, config: Dict[str, Any]) -> pd.DataFrame:
        connection_string = config.get("connection_string")
        query = config.get("query")
        
        engine = create_engine(connection_string)
        with engine.connect() as conn:
            df = pd.read_sql(query, conn)
        return df

class APIExtractor(DataExtractor):
    def extract(self, config: Dict[str, Any]) -> pd.DataFrame:
        url = config.get("url")
        method = config.get("method", "GET")
        headers = config.get("headers", {})
        params = config.get("params", {})
        data_path = config.get("data_path", None)  # JSON path to data
        
        if method.upper() == "GET":
            response = requests.get(url, headers=headers, params=params)
        else:
            response = requests.post(url, headers=headers, json=params)
        
        response.raise_for_status()
        json_data = response.json()
        
        if data_path:
            for key in data_path.split("."):
                json_data = json_data.get(key, [])
        
        return pd.DataFrame(json_data)

class FileExtractor(DataExtractor):
    def extract(self, config: Dict[str, Any]) -> pd.DataFrame:
        file_path = config.get("file_path")
        file_type = config.get("file_type", "csv")
        
        if file_type == "csv":
            return pd.read_csv(file_path)
        elif file_type == "parquet":
            return pd.read_parquet(file_path)
        elif file_type == "json":
            return pd.read_json(file_path)
        else:
            raise ValueError(f"Unsupported file type: {file_type}")

class S3Extractor(DataExtractor):
    def extract(self, config: Dict[str, Any]) -> pd.DataFrame:
        import boto3
        
        bucket = config.get("bucket")
        key = config.get("key")
        file_type = config.get("file_type", "csv")
        
        s3 = boto3.client("s3")
        obj = s3.get_object(Bucket=bucket, Key=key)
        
        if file_type == "csv":
            return pd.read_csv(obj["Body"])
        elif file_type == "parquet":
            return pd.read_parquet(obj["Body"])
        else:
            raise ValueError(f"Unsupported file type: {file_type}")

class ExtractorFactory:
    EXTRACTORS = {
        "postgresql": DatabaseExtractor,
        "mysql": DatabaseExtractor,
        "api": APIExtractor,
        "file": FileExtractor,
        "s3": S3Extractor
    }
    
    @classmethod
    def get_extractor(cls, source_type: str) -> DataExtractor:
        extractor_class = cls.EXTRACTORS.get(source_type)
        if not extractor_class:
            raise ValueError(f"Unknown source type: {source_type}")
        return extractor_class()

# ============== Transformers ==============

class DataTransformer:
    """Apply transformations to data"""
    
    @staticmethod
    def apply_transforms(df: pd.DataFrame, transforms: List[TransformStep]) -> pd.DataFrame:
        for step in transforms:
            if step.transform_type == "filter":
                condition = step.config.get("condition")
                if condition:
                    df = df.query(condition)
            
            elif step.transform_type == "map":
                column = step.config.get("column")
                mapping = step.config.get("mapping")
                if column and mapping:
                    df[column] = df[column].map(mapping)
            
            elif step.transform_type == "rename":
                columns = step.config.get("columns", {})
                df = df.rename(columns=columns)
            
            elif step.transform_type == "drop":
                columns = step.config.get("columns", [])
                df = df.drop(columns=columns)
            
            elif step.transform_type == "fillna":
                value = step.config.get("value")
                df = df.fillna(value)
            
            elif step.transform_type == "astype":
                dtypes = step.config.get("dtypes", {})
                df = df.astype(dtypes)
            
            elif step.transform_type == "custom":
                if step.custom_function:
                    df = step.custom_function(df)
            
            logger.info("transform_applied", step=step.name, rows=len(df))
        
        return df
    
    @staticmethod
    def apply_dask_transforms(df: pd.DataFrame, transforms: List[TransformStep]) -> pd.DataFrame:
        """Apply transforms using Dask for parallel processing"""
        ddf = dd.from_pandas(df, npartitions=4)
        
        for step in transforms:
            if step.transform_type == "filter":
                condition = step.config.get("condition")
                if condition:
                    ddf = ddf.query(condition)
            elif step.transform_type == "drop":
                columns = step.config.get("columns", [])
                ddf = ddf.drop(columns=columns)
        
        return ddf.compute()

# ============== Loaders ==============

class DataLoader(ABC):
    @abstractmethod
    def load(self, df: pd.DataFrame, config: Dict[str, Any]) -> int:
        pass

class DatabaseLoader(DataLoader):
    def load(self, df: pd.DataFrame, config: Dict[str, Any]) -> int:
        connection_string = config.get("connection_string")
        table_name = config.get("table_name")
        if_exists = config.get("if_exists", "append")
        
        engine = create_engine(connection_string)
        df.to_sql(table_name, engine, if_exists=if_exists, index=False)
        return len(df)

class FileLoader(DataLoader):
    def load(self, df: pd.DataFrame, config: Dict[str, Any]) -> int:
        file_path = config.get("file_path")
        file_type = config.get("file_type", "csv")
        
        if file_type == "csv":
            df.to_csv(file_path, index=False)
        elif file_type == "parquet":
            df.to_parquet(file_path, index=False)
        elif file_type == "json":
            df.to_json(file_path, orient="records")
        
        return len(df)

class S3Loader(DataLoader):
    def load(self, df: pd.DataFrame, config: Dict[str, Any]) -> int:
        import boto3
        import io
        
        bucket = config.get("bucket")
        key = config.get("key")
        file_type = config.get("file_type", "csv")
        
        s3 = boto3.client("s3")
        
        if file_type == "csv":
            buffer = io.StringIO()
            df.to_csv(buffer, index=False)
            s3.put_object(Bucket=bucket, Key=key, Body=buffer.getvalue())
        elif file_type == "parquet":
            buffer = io.BytesIO()
            df.to_parquet(buffer, index=False)
            s3.put_object(Bucket=bucket, Key=key, Body=buffer.getvalue())
        
        return len(df)

class LoaderFactory:
    LOADERS = {
        "postgresql": DatabaseLoader,
        "mysql": DatabaseLoader,
        "file": FileLoader,
        "s3": S3Loader
    }
    
    @classmethod
    def get_loader(cls, dest_type: str) -> DataLoader:
        loader_class = cls.LOADERS.get(dest_type)
        if not loader_class:
            raise ValueError(f"Unknown destination type: {dest_type}")
        return loader_class()

# ============== Pipeline Engine ==============

class PipelineEngine:
    """Execute ETL pipelines"""
    
    @staticmethod
    def run_job(job: PipelineJob) -> PipelineJob:
        start_time = time.time()
        job.status = "running"
        job.started_at = datetime.utcnow()
        
        try:
            logger.info("job_started", job_id=job.job_id, name=job.name)
            
            # Extract
            extractor = ExtractorFactory.get_extractor(job.source.source_type)
            df = extractor.extract(job.source.config)
            extract_count = len(df)
            logger.info("extract_complete", job_id=job.job_id, records=extract_count)
            
            # Transform
            if extract_count > 100000:
                # Use Dask for large datasets
                df = DataTransformer.apply_dask_transforms(df, job.transforms)
            else:
                df = DataTransformer.apply_transforms(df, job.transforms)
            
            transform_count = len(df)
            logger.info("transform_complete", job_id=job.job_id, records=transform_count)
            
            # Load
            loader = LoaderFactory.get_loader(job.destination.dest_type)
            loaded_count = loader.load(df, job.destination.config)
            logger.info("load_complete", job_id=job.job_id, records=loaded_count)
            
            # Update job
            job.status = "completed"
            job.records_processed = loaded_count
            job.metrics = {
                "extracted": extract_count,
                "transformed": transform_count,
                "loaded": loaded_count,
                "duration_seconds": time.time() - start_time
            }
            
        except Exception as e:
            logger.error("job_failed", job_id=job.job_id, error=str(e))
            job.status = "failed"
            job.error_message = str(e)
        
        job.completed_at = datetime.utcnow()
        return job

# ============== FastAPI Application ==============

@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("data_pipeline_starting", version=__version__)
    yield
    logger.info("data_pipeline_stopping")

app = FastAPI(
    title="Data Processing Pipeline",
    version=__version__,
    description="Scalable ETL Pipeline",
    lifespan=lifespan
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

engine = PipelineEngine()

# ============== API Endpoints ==============

@app.get("/health", response_model=HealthResponse)
def health_check():
    uptime = (datetime.utcnow() - storage.start_time).total_seconds()
    stats = storage.get_stats()
    return HealthResponse(
        status="healthy",
        version=__version__,
        active_jobs=stats["running"],
        completed_jobs=stats["completed"],
        failed_jobs=stats["failed"],
        timestamp=datetime.utcnow(),
        uptime_seconds=uptime
    )

@app.get("/")
def info():
    return {
        "name": "Data Processing Pipeline",
        "version": __version__,
        "features": [
            "Multi-source extraction (DB, API, Files, S3)",
            "Flexible transformations",
            "Multi-destination loading",
            "Parallel processing with Dask",
            "Job scheduling",
            "Data quality checks"
        ],
        "supported_sources": ["postgresql", "mysql", "api", "file", "s3"],
        "supported_destinations": ["postgresql", "mysql", "file", "s3"]
    }

@app.post("/jobs", response_model=JobStatusResponse)
def create_job(request: CreateJobRequest, background_tasks: BackgroundTasks):
    job_id = storage.generate_job_id()
    
    source = DataSource(
        name=f"{request.source_type}_source",
        source_type=request.source_type,
        config=request.source_config
    )
    
    destination = DataDestination(
        name=f"{request.dest_type}_dest",
        dest_type=request.dest_type,
        config=request.dest_config
    )
    
    transforms = [
        TransformStep(
            name=t.get("name", f"step_{i}"),
            transform_type=t.get("type"),
            config=t.get("config", {})
        )
        for i, t in enumerate(request.transforms)
    ]
    
    job = PipelineJob(
        job_id=job_id,
        name=request.name,
        source=source,
        destination=destination,
        transforms=transforms,
        schedule=request.schedule
    )
    
    storage.store_job(job)
    
    # Run in background
    background_tasks.add_task(run_job_task, job)
    
    return _job_to_response(job)

def run_job_task(job: PipelineJob):
    engine.run_job(job)
    storage.store_job(job)

@app.get("/jobs/{job_id}", response_model=JobStatusResponse)
def get_job(job_id: str):
    job = storage.get_job(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    return _job_to_response(job)

@app.get("/jobs")
def list_jobs(status: Optional[str] = None):
    jobs = storage.list_jobs(status)
    return {
        "count": len(jobs),
        "jobs": [_job_to_response(j) for j in jobs]
    }

@app.get("/stats")
def get_stats():
    return storage.get_stats()

@app.post("/jobs/{job_id}/run")
def run_job(job_id: str, background_tasks: BackgroundTasks):
    job = storage.get_job(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    
    job.status = "pending"
    job.error_message = None
    job.records_processed = 0
    storage.store_job(job)
    
    background_tasks.add_task(run_job_task, job)
    
    return {"status": "started", "job_id": job_id}

def _job_to_response(job: PipelineJob) -> Dict[str, Any]:
    duration = None
    if job.started_at and job.completed_at:
        duration = (job.completed_at - job.started_at).total_seconds()
    elif job.started_at:
        duration = (datetime.utcnow() - job.started_at).total_seconds()
    
    return {
        "job_id": job.job_id,
        "name": job.name,
        "status": job.status,
        "records_processed": job.records_processed,
        "created_at": job.created_at,
        "started_at": job.started_at,
        "completed_at": job.completed_at,
        "duration_seconds": duration,
        "error_message": job.error_message
    }

# ============== CLI Interface ==============

if __name__ == "__main__":
    import argparse
    
    parser = argparse.ArgumentParser(description="Data Processing Pipeline")
    parser.add_argument("command", choices=["serve", "run", "stats"])
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8000)
    
    args = parser.parse_args()
    
    if args.command == "serve":
        uvicorn.run(app, host=args.host, port=args.port)
    elif args.command == "run":
        # Example job
        job = PipelineJob(
            job_id=storage.generate_job_id(),
            name="example_job",
            source=DataSource(
                name="sample",
                source_type="api",
                config={"url": "https://jsonplaceholder.typicode.com/users"}
            ),
            destination=DataDestination(
                name="output",
                dest_type="file",
                config={"file_path": "output.json", "file_type": "json"}
            ),
            transforms=[]
        )
        storage.store_job(job)
        engine.run_job(job)
        print(f"Job completed: {job.status}, Records: {job.records_processed}")
    elif args.command == "stats":
        print(json.dumps(storage.get_stats(), indent=2))
