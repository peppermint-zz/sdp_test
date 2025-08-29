from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.google.cloud.operators.bigquery import BigQueryCheckOperator
from airflow.providers.google.cloud.operators.functions import CloudFunctionInvokeFunctionOperator
from airflow.providers.google.cloud.transfers.bigquery_to_bigquery import BigQueryToBigQueryOperator
from airflow.operators.python import PythonOperator
import os
import logging

# Configuration from environment variables
PROJECT_ID = os.environ.get('PROJECT_ID') or "clean-respect-233409"
DATASET_ID = os.environ.get('DATASET_ID') or "sdp_demo_dataset"
REGION = os.environ.get('REGION') or "us-central1"

# Default arguments
default_args = {
    'owner': 'data-governance-team',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

# DAG definition
dag = DAG(
    'sdp_data_pipeline',
    default_args=default_args,
    description='SDP (DLP) Data Processing Pipeline',
    schedule_interval=timedelta(hours=6),  # Run every 6 hours
    catchup=False,
    tags=['sdp', 'dlp', 'data-governance', 'bigquery'],
)


def log_pipeline_start(**context):
    logging.info(
        f"Starting SDP pipeline for project: {PROJECT_ID}, dataset: {DATASET_ID}")
    return {
        'project_id': PROJECT_ID,
        'dataset_id': DATASET_ID,
        'pipeline_start': datetime.now().isoformat()
    }


# Task 1: Log pipeline start
start_pipeline = PythonOperator(
    task_id='start_pipeline',
    python_callable=log_pipeline_start,
    dag=dag,
)
sql = f"""
    SELECT COUNT(*) as row_count 
    FROM `{PROJECT_ID}.{DATASET_ID}.staging_input`
    WHERE DATE(created_at) >= DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY)
    """,
print(sql)
# Task 2: Check if source data exists
check_source_data = BigQueryCheckOperator(
    task_id='check_source_data',
    sql=f"""
    SELECT COUNT(*) as row_count 
    FROM `{PROJECT_ID}.{DATASET_ID}.staging_input`
    WHERE DATE(created_at) >= DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY)
    """,
    dag=dag,
)

# Task 3: Clear staging table for fresh data
clear_staging_table = BigQueryCheckOperator(
    task_id='clear_staging_table',
    sql=f"""
    DELETE FROM `{PROJECT_ID}.{DATASET_ID}.staging` WHERE TRUE;
    SELECT 'Staging table cleared' as status
    """,
    dag=dag,
)

# Task 4: Run SDP processing via Cloud Function


def prepare_sdp_payload(**context):
    return {
        'project_id': PROJECT_ID,
        'dataset_id': DATASET_ID,
        'source_table': 'staging_input',
        'target_table': 'staging'
    }


process_with_sdp = CloudFunctionInvokeFunctionOperator(
    task_id='process_with_sdp',
    project_id=PROJECT_ID,
    location=REGION,
    function_id='process-sdp-pipeline',
    input_data=prepare_sdp_payload(),
    dag=dag,
)

# Task 5: Validate SDP results
validate_sdp_results = BigQueryCheckOperator(
    task_id='validate_sdp_results',
    sql=f"""
    SELECT COUNT(*) as processed_count
    FROM `{PROJECT_ID}.{DATASET_ID}.staging`
    WHERE dlp_job_id IS NOT NULL
    """,
    dag=dag,
)

# Task 6: Copy validated data to native table
copy_to_native = BigQueryToBigQueryOperator(
    task_id='copy_to_native',
    source_project_dataset_tables=[f'{PROJECT_ID}.{DATASET_ID}.staging'],
    destination_project_dataset_table=f'{PROJECT_ID}.{DATASET_ID}.native',
    write_disposition='WRITE_APPEND',
    create_disposition='CREATE_IF_NEEDED',
    dag=dag,
)

# Task 7: Data quality validation
final_data_quality_check = BigQueryCheckOperator(
    task_id='final_data_quality_check',
    sql=f"""
    SELECT 
        COUNT(*) as total_rows,
        COUNT(CASE WHEN email LIKE '%***%' THEN 1 END) as masked_emails,
        COUNT(CASE WHEN ssn LIKE '***%' THEN 1 END) as masked_ssn,
        COUNT(CASE WHEN credit_card LIKE '****%' THEN 1 END) as masked_credit_cards
    FROM `{PROJECT_ID}.{DATASET_ID}.native`
    WHERE DATE(created_at) >= DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY)
    """,
    dag=dag,
)

# Task 8: Update analysis summary


def update_analysis_summary(**context):
    from google.cloud import bigquery
    client = bigquery.Client()

    # Get processing results from previous tasks
    sdp_results = context['task_instance'].xcom_pull(
        task_ids='process_with_sdp')

    summary_query = f"""
    INSERT INTO `{PROJECT_ID}.{DATASET_ID}.metadata_analysis_results`
    SELECT 
      'pipeline_completion' as analysis_type,
      CURRENT_TIMESTAMP() as analysis_timestamp,
      CONCAT('Pipeline completed successfully. Processed records: ', 
             CAST((SELECT COUNT(*) FROM `{PROJECT_ID}.{DATASET_ID}.staging`) AS STRING)) as notes,
      1 as tables_analyzed,
      COALESCE((SELECT COUNT(DISTINCT CASE 
        WHEN email LIKE '%***%' THEN 'email'
        WHEN ssn LIKE '***%' THEN 'ssn' 
        WHEN credit_card LIKE '****%' THEN 'credit_card'
        ELSE NULL END) FROM `{PROJECT_ID}.{DATASET_ID}.staging`), 0) as sensitive_columns_found
    """

    job = client.query(summary_query)
    job.result()

    logging.info("Analysis summary updated successfully")
    return "Analysis summary updated"


update_summary = PythonOperator(
    task_id='update_analysis_summary',
    python_callable=update_analysis_summary,
    dag=dag,
)

# Task 9: Cleanup old data (optional)
cleanup_old_data = BigQueryCheckOperator(
    task_id='cleanup_old_data',
    sql=f"""
    DELETE FROM `{PROJECT_ID}.{DATASET_ID}.staging`
    WHERE DATE(processing_timestamp) < DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY);
    
    DELETE FROM `{PROJECT_ID}.{DATASET_ID}.native`
    WHERE DATE(last_updated) < DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY);
    
    SELECT 'Cleanup completed' as status
    """,
    dag=dag,
)

# Set task dependencies
start_pipeline >> check_source_data >> clear_staging_table >> process_with_sdp
process_with_sdp >> validate_sdp_results >> copy_to_native >> final_data_quality_check
final_data_quality_check >> update_summary >> cleanup_old_data
