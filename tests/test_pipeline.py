"""Tests for Data Processing Pipeline"""

import pytest
from fastapi.testclient import TestClient
import pandas as pd

from pipeline import app, storage, PipelineJob, DataSource, DataDestination, TransformStep, DataTransformer

client = TestClient(app)


class TestHealth:
    def test_health_check(self):
        response = client.get("/health")
        assert response.status_code == 200
        data = response.json()
        assert data["status"] == "healthy"

    def test_info(self):
        response = client.get("/")
        assert response.status_code == 200
        assert "Data Processing Pipeline" in response.json()["name"]


class TestJobs:
    def test_create_job(self):
        request = {
            "name": "test_job",
            "source_type": "api",
            "source_config": {"url": "https://jsonplaceholder.typicode.com/users"},
            "dest_type": "file",
            "dest_config": {"file_path": "/tmp/test_output.json", "file_type": "json"},
            "transforms": [
                {"name": "select_columns", "type": "drop", "config": {"columns": ["address"]}}
            ]
        }
        response = client.post("/jobs", json=request)
        assert response.status_code == 200
        data = response.json()
        assert data["name"] == "test_job"
        assert "job_id" in data

    def test_list_jobs(self):
        response = client.get("/jobs")
        assert response.status_code == 200
        data = response.json()
        assert "jobs" in data
        assert "count" in data

    def test_get_job_not_found(self):
        response = client.get("/jobs/nonexistent")
        assert response.status_code == 404

    def test_get_stats(self):
        response = client.get("/stats")
        assert response.status_code == 200
        data = response.json()
        assert "total" in data
        assert "completed" in data


class TestTransforms:
    def test_filter_transform(self):
        df = pd.DataFrame({"age": [20, 30, 40, 50], "name": ["a", "b", "c", "d"]})
        step = TransformStep(name="filter_adults", transform_type="filter", config={"condition": "age >= 30"})
        result = DataTransformer.apply_transforms(df, [step])
        assert len(result) == 3
        assert all(result["age"] >= 30)

    def test_drop_transform(self):
        df = pd.DataFrame({"a": [1, 2], "b": [3, 4], "c": [5, 6]})
        step = TransformStep(name="drop_b", transform_type="drop", config={"columns": ["b"]})
        result = DataTransformer.apply_transforms(df, [step])
        assert "b" not in result.columns
        assert "a" in result.columns

    def test_fillna_transform(self):
        df = pd.DataFrame({"a": [1, None, 3], "b": [None, 2, 3]})
        step = TransformStep(name="fill_zeros", transform_type="fillna", config={"value": 0})
        result = DataTransformer.apply_transforms(df, [step])
        assert result["a"].isna().sum() == 0
        assert result["b"].isna().sum() == 0
