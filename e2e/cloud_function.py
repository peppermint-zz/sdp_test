# main.py - Cloud Function for DLP Processing
import json
import logging
import os
from datetime import datetime
from google.cloud import dlp_v2
from google.cloud import bigquery
from google.cloud.exceptions import GoogleCloudError
import functions_framework


def get_table_metadata(project_id, dataset_id, table_name):
    """Extract table metadata using BigQuery INFORMATION_SCHEMA"""
    client = bigquery.Client()

    # Query table metadata
    metadata_query = f"""
    SELECT 
      table_name,
      table_type,
      creation_time,
      row_count,
      size_bytes
    FROM `{project_id}.{dataset_id}.__TABLES__`
    WHERE table_id = '{table_name}'
    """

    # Query column metadata
    columns_query = f"""
    SELECT 
      column_name,
      ordinal_position,
      is_nullable,
      data_type,
      is_partitioning_column,
      clustering_ordinal_position
    FROM `{project_id}.{dataset_id}.INFORMATION_SCHEMA.COLUMNS`
    WHERE table_name = '{table_name}'
    ORDER BY ordinal_position
    """

    try:
        # Get table info
        table_job = client.query(metadata_query)
        table_result = list(table_job.result())

        # Get column info
        columns_job = client.query(columns_query)
        columns_result = list(columns_job.result())

        if not table_result:
            return None

        table_info = table_result[0]

        metadata = {
            'table_name': table_info.table_name,
            'table_type': table_info.table_type,
            'creation_time': table_info.creation_time.isoformat() if table_info.creation_time else None,
            'row_count': table_info.row_count,
            'size_bytes': table_info.size_bytes,
            'columns': []
        }

        for col in columns_result:
            metadata['columns'].append({
                'name': col.column_name,
                'position': col.ordinal_position,
                'data_type': col.data_type,
                'is_nullable': col.is_nullable,
                'is_partitioning_column': col.is_partitioning_column
            })

        return metadata

    except Exception as e:
        logging.error(f"Error extracting metadata: {str(e)}")
        return None


def run_dlp_inspection(project_id, dataset_id, table_name, columns_to_inspect=None):
    """Run DLP inspection on BigQuery table"""

    dlp_client = dlp_v2.DlpServiceClient()

    # Configure inspection
    inspect_config = {
        "info_types": [
            {"name": "EMAIL_ADDRESS"},
            {"name": "PHONE_NUMBER"},
            {"name": "US_SOCIAL_SECURITY_NUMBER"},
            {"name": "PERSON_NAME"},
            {"name": "CREDIT_CARD_NUMBER"},
            {"name": "STREET_ADDRESS"},
            {"name": "DATE_OF_BIRTH"},
            {"name": "US_BANK_ROUTING_MICR"}
        ],
        "min_likelihood": dlp_v2.Likelihood.POSSIBLE,
        "limits": {
            "max_findings_per_request": 1000
        },
        "include_quote": True
    }

    # Configure BigQuery source
    big_query_options = {
        "table_reference": {
            "project_id": project_id,
            "dataset_id": dataset_id,
            "table_id": table_name
        }
    }

    if columns_to_inspect:
        big_query_options["identifying_fields"] = [
            {"name": col} for col in columns_to_inspect
        ]

    storage_config = {
        "big_query_options": big_query_options
    }

    # Create inspection job
    inspect_job = {
        "inspect_config": inspect_config,
        "storage_config": storage_config
    }

    parent = f"projects/{project_id}/locations/global"

    try:
        # Create DLP job
        operation = dlp_client.create_dlp_job(
            request={
                "parent": parent,
                "inspect_job": inspect_job
            }
        )

        job_name = operation.name
        logging.info(f"DLP inspection job created: {job_name}")

        # Wait for job completion (simplified for demo)
        import time
        max_wait_time = 300  # 5 minutes
        wait_interval = 10   # 10 seconds
        elapsed_time = 0

        while elapsed_time < max_wait_time:
            job = dlp_client.get_dlp_job(request={"name": job_name})

            if job.state == dlp_v2.DlpJob.JobState.DONE:
                break
            elif job.state == dlp_v2.DlpJob.JobState.FAILED:
                return {"error": f"DLP job failed: {job.errors}"}

            time.sleep(wait_interval)
            elapsed_time += wait_interval

        if elapsed_time >= max_wait_time:
            return {"error": "DLP job timed out"}

        # Process results
        findings_summary = {}
        column_findings = {}

        if hasattr(job, 'inspect_details') and job.inspect_details.result:
            # Summary statistics
            if hasattr(job.inspect_details.result, 'info_type_stats'):
                for stat in job.inspect_details.result.info_type_stats:
                    findings_summary[stat.info_type.name] = stat.count

            # Individual findings
            if hasattr(job.inspect_details.result, 'findings'):
                for finding in job.inspect_details.result.findings:
                    info_type = finding.info_type.name
                    location = finding.location

                    if hasattr(location, 'record_location'):
                        field_id = location.record_location.field_id.name

                        if field_id not in column_findings:
                            column_findings[field_id] = []

                        column_findings[field_id].append({
                            'info_type': info_type,
                            'likelihood': finding.likelihood.name,
                            'quote': finding.quote if hasattr(finding, 'quote') else None
                        })

        return {
            'job_name': job_name,
            'job_state': job.state.name,
            'findings_summary': findings_summary,
            'column_findings': column_findings,
            'total_findings': sum(findings_summary.values()) if findings_summary else 0
        }

    except Exception as e:
        logging.error(f"Error running DLP inspection: {str(e)}")
        return {"error": str(e)}


def mask_sensitive_data(project_id, dataset_id, source_table, target_table, dlp_findings):
    """Apply data masking based on DLP findings"""

    client = bigquery.Client()

    # Build masking query based on findings
    masking_rules = {
        'EMAIL_ADDRESS': "REGEXP_REPLACE({col}, r'(.{{3}}).*(@.*)', r'\\1***\\2')",
        'PHONE_NUMBER': "REGEXP_REPLACE({col}, r'(\\d{{3}})-(\\d{{3}})-(\\d{{4}})', r'\\1-***-\\2')",
        'US_SOCIAL_SECURITY_NUMBER': "REGEXP_REPLACE({col}, r'(\\d{{3}})-(\\d{{2}})-(\\d{{4}})', r'***-**-\\3')",
        'CREDIT_CARD_NUMBER': "REGEXP_REPLACE({col}, r'(\\d{{4}})-(\\d{{4}})-(\\d{{4}})-(\\d{{4}})', r'****-****-****-\\4')"
    }

    # Get table schema
    table_ref = client.dataset(dataset_id).table(source_table)
    table = client.get_table(table_ref)

    select_clauses = []

    for field in table.schema:
        col_name = field.name

        # Check if column has sensitive data
        if col_name in dlp_findings.get('column_findings', {}):
            findings_for_col = dlp_findings['column_findings'][col_name]

            # Apply masking based on the most sensitive finding
            masked_col = col_name
            for finding in findings_for_col:
                info_type = finding['info_type']
                if info_type in masking_rules:
                    masked_col = masking_rules[info_type].format(col=col_name)
                    break

            select_clauses.append(f"{masked_col} as {col_name}")
        else:
            select_clauses.append(col_name)

    # Add DLP metadata columns
    select_clauses.extend([
        f"'{dlp_findings.get('job_name', '')}' as dlp_job_id",
        "CURRENT_TIMESTAMP() as processing_timestamp"
    ])

    # Build and execute masking query
    masking_query = f"""
    INSERT INTO `{project_id}.{dataset_id}.{target_table}`
    SELECT {', '.join(select_clauses)}
    FROM `{project_id}.{dataset_id}.{source_table}`
    """

    try:
        job = client.query(masking_query)
        job.result()  # Wait for completion

        return {
            'status': 'success',
            'masked_records': job.num_dml_affected_rows,
            'query': masking_query
        }

    except Exception as e:
        logging.error(f"Error applying masking: {str(e)}")
        return {"error": str(e)}


@functions_framework.http
def process_sdp_pipeline(request):
    """Main Cloud Function entry point for SDP processing"""

    try:
        request_json = request.get_json(silent=True)

        if not request_json:
            return {"error": "No JSON payload provided"}, 400

        # Extract parameters
        project_id = request_json.get('project_id')
        dataset_id = request_json.get('dataset_id')
        source_table = request_json.get('source_table', 'staging_input')
        target_table = request_json.get('target_table', 'staging')
        columns_to_inspect = request_json.get('columns_to_inspect')

        if not project_id or not dataset_id:
            return {"error": "project_id and dataset_id are required"}, 400

        results = {
            'timestamp': datetime.now().isoformat(),
            'project_id': project_id,
            'dataset_id': dataset_id,
            'source_table': source_table,
            'target_table': target_table
        }

        # Step 1: Extract metadata
        logging.info(f"Extracting metadata for {source_table}")
        metadata = get_table_metadata(project_id, dataset_id, source_table)

        if not metadata:
            return {"error": f"Table {source_table} not found"}, 404

        results['metadata'] = metadata

        # Step 2: Run DLP inspection
        logging.info(f"Running DLP inspection on {source_table}")
        dlp_results = run_dlp_inspection(
            project_id, dataset_id, source_table, columns_to_inspect)

        if 'error' in dlp_results:
            return {"error": f"DLP inspection failed: {dlp_results['error']}"}, 500

        results['dlp_analysis'] = dlp_results

        # Step 3: Apply masking and store in staging table
        logging.info(f"Applying masking and storing in {target_table}")
        masking_results = mask_sensitive_data(
            project_id, dataset_id, source_table, target_table, dlp_results)

        if 'error' in masking_results:
            return {"error": f"Data masking failed: {masking_results['error']}"}, 500

        results['masking_results'] = masking_results

        # Step 4: Update metadata analysis results
        client = bigquery.Client()
        update_query = f"""
        INSERT INTO `{project_id}.{dataset_id}.metadata_analysis_results`
        SELECT 
          'dlp_processing' as analysis_type,
          CURRENT_TIMESTAMP() as analysis_timestamp,
          'DLP analysis completed successfully' as notes,
          1 as tables_analyzed,
          {len(dlp_results.get('column_findings', {}))} as sensitive_columns_found
        """

        job = client.query(update_query)
        job.result()

        return {
            "status": "success",
            "message": f"SDP pipeline completed for {source_table}",
            "results": results
        }

    except Exception as e:
        logging.error(f"Pipeline error: {str(e)}")
        return {"status": "error", "message": str(e)}, 500
