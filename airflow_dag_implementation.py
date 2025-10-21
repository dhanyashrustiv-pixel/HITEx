"""
HITEx Data Pipeline - End-to-End Orchestration
Orchestrates data flow from Raw → Staging → Analytics layers
"""

from datetime import datetime, timedelta
from typing import Dict, List, Any
import logging
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.providers.google.cloud.transfers.local_to_gcs import LocalFilesystemToGCSOperator
from airflow.providers.google.cloud.operators.bigquery import (
    BigQueryCreateEmptyDatasetOperator,
    BigQueryInsertJobOperator,
)
from airflow.utils.task_group import TaskGroup
from airflow.exceptions import AirflowException
from airflow.models import Variable

import pandas as pd
import json

# Configuration
PROJECT_ID = Variable.get("gcp_project_id", default_var="hitex-data-platform")
GCS_BUCKET = Variable.get("gcs_bucket", default_var="hitex-data-lake")
DATASET_RAW = "hitex_raw"
DATASET_STAGING = "hitex_staging"
DATASET_ANALYTICS = "hitex_analytics"

logger = logging.getLogger(__name__)


# UTILITY FUNCTIONS

def validate_csv_schema(file_path: str, expected_columns: List[str]) -> bool:
    """
    Validate CSV file has expected schema
    
    Args:
        file_path: Path to CSV file
        expected_columns: List of expected column names
        
    Returns:
        True if valid, raises exception otherwise
    """
    try:
        df = pd.read_csv(file_path, nrows=1)
        actual_columns = set(df.columns.str.strip().str.lower())
        expected_columns_set = set([col.lower() for col in expected_columns])
        
        missing_columns = expected_columns_set - actual_columns
        if missing_columns:
            raise ValueError(f"Missing required columns: {missing_columns}")
        
        logger.info(f"Schema validation passed for {file_path}")
        return True
        
    except Exception as e:
        logger.error(f"Schema validation failed: {str(e)}")
        raise AirflowException(f"Schema validation failed: {str(e)}")


def check_data_quality(file_path: str, quality_rules: Dict[str, Any]) -> Dict[str, Any]:
    """
    Perform data quality checks on CSV file
    
    Args:
        file_path: Path to CSV file
        quality_rules: Dictionary of quality rules to apply
        
    Returns:
        Dictionary with quality check results
    """
    try:
        df = pd.read_csv(file_path)
        results = {
            "file": file_path,
            "row_count": len(df),
            "checks_passed": [],
            "checks_failed": [],
            "warnings": []
        }
        
        # Check for null values in required fields
        if "required_fields" in quality_rules:
            for field in quality_rules["required_fields"]:
                null_count = df[field].isnull().sum()
                if null_count > 0:
                    results["checks_failed"].append({
                        "rule": "no_nulls",
                        "field": field,
                        "null_count": int(null_count)
                    })
                else:
                    results["checks_passed"].append(f"no_nulls:{field}")
        
        # Check for duplicates
        if "unique_fields" in quality_rules:
            for field in quality_rules["unique_fields"]:
                dup_count = df[field].duplicated().sum()
                if dup_count > 0:
                    results["warnings"].append({
                        "rule": "uniqueness",
                        "field": field,
                        "duplicate_count": int(dup_count)
                    })
        
        # Check for negative values in numeric fields
        if "positive_fields" in quality_rules:
            for field in quality_rules["positive_fields"]:
                if df[field].dtype in ['int64', 'float64']:
                    negative_count = (df[field] < 0).sum()
                    if negative_count > 0:
                        results["checks_failed"].append({
                            "rule": "positive_values",
                            "field": field,
                            "negative_count": int(negative_count)
                        })
        
        # Log results
        logger.info(f"Quality checks completed: {json.dumps(results, indent=2)}")
        
        # Fail if critical checks failed
        if results["checks_failed"]:
            raise AirflowException(f"Data quality checks failed: {results['checks_failed']}")
        
        return results
        
    except Exception as e:
        logger.error(f"Data quality check failed: {str(e)}")
        raise AirflowException(f"Data quality check failed: {str(e)}")


# EXTRACTION TASKS

def extract_orders_from_csv(**context):
    """
    Extract orders data from CSV source
    Simulates reading from OLTP database
    """
    try:
        source_file = Variable.get("orders_source_csv", default_var="/tmp/orders.csv")
        target_file = f"/tmp/raw_orders_{context['ds_nodash']}.csv"
        
        # Validate schema
        expected_columns = ["order_id", "customer_id", "order_date", "total_amount", 
                          "status", "channel"]
        validate_csv_schema(source_file, expected_columns)
        
        # Read and enrich with metadata
        df = pd.read_csv(source_file)
        df['_extraction_timestamp'] = datetime.now().isoformat()
        df['_source_file'] = source_file
        df['_batch_id'] = context['run_id']
        
        # Save to temporary location
        df.to_csv(target_file, index=False)
        
        logger.info(f"Extracted {len(df)} orders to {target_file}")
        
        # Push file path to XCom for next tasks
        context['task_instance'].xcom_push(key='raw_orders_file', value=target_file)
        
        return {"status": "success", "rows_extracted": len(df), "file": target_file}
        
    except Exception as e:
        logger.error(f"Order extraction failed: {str(e)}")
        raise AirflowException(f"Order extraction failed: {str(e)}")


def extract_products_from_csv(**context):
    """Extract products data from CSV source"""
    try:
        source_file = Variable.get("products_source_csv", default_var="/tmp/products.csv")
        target_file = f"/tmp/raw_products_{context['ds_nodash']}.csv"
        
        expected_columns = ["product_id", "sku", "product_name", "category", 
                          "unit_cost", "retail_price"]
        validate_csv_schema(source_file, expected_columns)
        
        df = pd.read_csv(source_file)
        df['_extraction_timestamp'] = datetime.now().isoformat()
        df['_source_file'] = source_file
        df['_batch_id'] = context['run_id']
        
        df.to_csv(target_file, index=False)
        
        logger.info(f"Extracted {len(df)} products to {target_file}")
        context['task_instance'].xcom_push(key='raw_products_file', value=target_file)
        
        return {"status": "success", "rows_extracted": len(df)}
        
    except Exception as e:
        logger.error(f"Product extraction failed: {str(e)}")
        raise AirflowException(f"Product extraction failed: {str(e)}")


# TRANSFORMATION TASKS

def transform_orders_to_staging(**context):
    """
    Transform raw orders to staging layer
    Applies cleaning, standardization, and business rules
    """
    try:
        # Get input file from XCom
        ti = context['task_instance']
        raw_file = ti.xcom_pull(task_ids='extract_orders', key='raw_orders_file')
        
        if not raw_file:
            raise AirflowException("No raw orders file found in XCom")
        
        # Read raw data
        df = pd.read_csv(raw_file)
        
        # Data transformations
        # 1. Standardize column names
        df.columns = df.columns.str.strip().str.lower()
        
        # 2. Clean and standardize status values
        status_mapping = {
            'pending': 'PENDING',
            'processing': 'PROCESSING',
            'shipped': 'SHIPPED',
            'delivered': 'DELIVERED',
            'cancelled': 'CANCELLED'
        }
        df['status'] = df['status'].str.lower().map(status_mapping)
        
        # 3. Parse dates
        df['order_date'] = pd.to_datetime(df['order_date'])
        
        # 4. Validate and clean numeric fields
        df['total_amount'] = pd.to_numeric(df['total_amount'], errors='coerce')
        df = df[df['total_amount'] > 0]  # Remove invalid amounts
        
        # 5. Add derived fields
        df['order_year'] = df['order_date'].dt.year
        df['order_month'] = df['order_date'].dt.month
        df['order_quarter'] = df['order_date'].dt.quarter
        
        # 6. Add transformation metadata
        df['_transformed_timestamp'] = datetime.now().isoformat()
        df['_transformation_version'] = '1.0'
        
        # Save staging file
        staging_file = f"/tmp/staging_orders_{context['ds_nodash']}.csv"
        df.to_csv(staging_file, index=False)
        
        logger.info(f"Transformed {len(df)} orders to staging")
        ti.xcom_push(key='staging_orders_file', value=staging_file)
        
        return {"status": "success", "rows_transformed": len(df)}
        
    except Exception as e:
        logger.error(f"Order transformation failed: {str(e)}")
        raise AirflowException(f"Order transformation failed: {str(e)}")


def transform_products_to_staging(**context):
    """Transform raw products to staging layer"""
    try:
        ti = context['task_instance']
        raw_file = ti.xcom_pull(task_ids='extract_products', key='raw_products_file')
        
        df = pd.read_csv(raw_file)
        df.columns = df.columns.str.strip().str.lower()
        
        # Standardize SKU format
        df['sku'] = df['sku'].str.upper().str.strip()
        
        # Calculate margin
        df['margin_amount'] = df['retail_price'] - df['unit_cost']
        df['margin_percentage'] = (df['margin_amount'] / df['retail_price'] * 100).round(2)
        
        df['_transformed_timestamp'] = datetime.now().isoformat()
        
        staging_file = f"/tmp/staging_products_{context['ds_nodash']}.csv"
        df.to_csv(staging_file, index=False)
        
        logger.info(f"Transformed {len(df)} products to staging")
        ti.xcom_push(key='staging_products_file', value=staging_file)
        
        return {"status": "success", "rows_transformed": len(df)}
        
    except Exception as e:
        logger.error(f"Product transformation failed: {str(e)}")
        raise AirflowException(f"Product transformation failed: {str(e)}")


def load_to_analytics_layer(**context):
    """
    Load staging data into final analytics layer
    Creates dimensional model
    """
    try:
        ti = context['task_instance']
        
        # Get staging files
        orders_file = ti.xcom_pull(task_ids='transform_orders', key='staging_orders_file')
        products_file = ti.xcom_pull(task_ids='transform_products', key='staging_products_file')
        
        # Read staging data
        orders_df = pd.read_csv(orders_file)
        products_df = pd.read_csv(products_file)
        
        # Create dimension tables
        dim_products = products_df[['product_id', 'sku', 'product_name', 'category', 
                                    'unit_cost', 'retail_price', 'margin_percentage']].copy()
        dim_products['is_active'] = True
        
        # Create fact table
        fact_orders = orders_df[['order_id', 'customer_id', 'product_id', 'order_date', 
                                'total_amount', 'status', 'channel', 
                                'order_year', 'order_month', 'order_quarter']].copy()
        
        # Save analytics files
        dim_products_file = f"/tmp/dim_products_{context['ds_nodash']}.csv"
        fact_orders_file = f"/tmp/fact_orders_{context['ds_nodash']}.csv"
        
        dim_products.to_csv(dim_products_file, index=False)
        fact_orders.to_csv(fact_orders_file, index=False)
        
        logger.info(f"Created analytics layer: {len(dim_products)} products, {len(fact_orders)} orders")
        
        ti.xcom_push(key='dim_products_file', value=dim_products_file)
        ti.xcom_push(key='fact_orders_file', value=fact_orders_file)
        
        return {"status": "success", 
                "dim_products": len(dim_products), 
                "fact_orders": len(fact_orders)}
        
    except Exception as e:
        logger.error(f"Analytics layer creation failed: {str(e)}")
        raise AirflowException(f"Analytics layer creation failed: {str(e)}")


# DATA QUALITY TASKS

def validate_orders_quality(**context):
    """Run data quality checks on orders"""
    ti = context['task_instance']
    staging_file = ti.xcom_pull(task_ids='transform_orders', key='staging_orders_file')
    
    quality_rules = {
        "required_fields": ["order_id", "customer_id", "total_amount"],
        "unique_fields": ["order_id"],
        "positive_fields": ["total_amount"]
    }
    
    return check_data_quality(staging_file, quality_rules)


def validate_products_quality(**context):
    """Run data quality checks on products"""
    ti = context['task_instance']
    staging_file = ti.xcom_pull(task_ids='transform_products', key='staging_products_file')
    
    quality_rules = {
        "required_fields": ["product_id", "sku", "product_name"],
        "unique_fields": ["product_id", "sku"],
        "positive_fields": ["unit_cost", "retail_price"]
    }
    
    return check_data_quality(staging_file, quality_rules)


# DAG DEFINITION

default_args = {
    'owner': 'data-engineering',
    'depends_on_past': False,
    'email': ['data-team@hitex.com'],
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'retry_exponential_backoff': True,
    'max_retry_delay': timedelta(minutes=30),
}

with DAG(
    'hitex_end_to_end_pipeline',
    default_args=default_args,
    description='HITEx end-to-end data pipeline: Raw → Staging → Analytics',
    schedule_interval='0 2 * * *',  # Run daily at 2 AM
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['hitex', 'etl', 'production'],
    max_active_runs=1,
) as dag:
    
    # Start marker
    start = DummyOperator(task_id='start')
    
     # EXTRACTION LAYER
     with TaskGroup('extraction_layer', tooltip='Extract data from sources') as extraction_group:
        
        extract_orders = PythonOperator(
            task_id='extract_orders',
            python_callable=extract_orders_from_csv,
            provide_context=True,
        )
        
        extract_products = PythonOperator(
            task_id='extract_products',
            python_callable=extract_products_from_csv,
            provide_context=True,
        )
    
     # TRANSFORMATION LAYER
     with TaskGroup('transformation_layer', tooltip='Transform to staging') as transformation_group:
        
        transform_orders = PythonOperator(
            task_id='transform_orders',
            python_callable=transform_orders_to_staging,
            provide_context=True,
        )
        
        transform_products = PythonOperator(
            task_id='transform_products',
            python_callable=transform_products_to_staging,
            provide_context=True,
        )
    
     # DATA QUALITY LAYER
     with TaskGroup('data_quality_layer', tooltip='Validate data quality') as quality_group:
        
        validate_orders = PythonOperator(
            task_id='validate_orders_quality',
            python_callable=validate_orders_quality,
            provide_context=True,
        )
        
        validate_products = PythonOperator(
            task_id='validate_products_quality',
            python_callable=validate_products_quality,
            provide_context=True,
        )
    
     # ANALYTICS LAYER
     load_analytics = PythonOperator(
        task_id='load_to_analytics_layer',
        python_callable=load_to_analytics_layer,
        provide_context=True,
    )
    
    # End marker
    end = DummyOperator(task_id='end')
    
    # DAG DEPENDENCIES
    start >> extraction_group >> transformation_group >> quality_group >> load_analytics >> end
