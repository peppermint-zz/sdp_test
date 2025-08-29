# Step 2: BigQuery Dataset and Test Data Creation
# ===============================================

export DATASET_ID="sdp_demo_dataset"

echo "Creating BigQuery dataset: $DATASET_ID"

# Create the dataset
bq mk --dataset \
    --location=$REGION \
    --description="Demo dataset for SDP (DLP) pipeline testing" \
    $PROJECT_ID:$DATASET_ID

# Create staging_input table with sample sensitive data
echo "Creating staging_input table with test data..."
bq query --use_legacy_sql=false "
CREATE OR REPLACE TABLE \`$PROJECT_ID.$DATASET_ID.staging_input\` AS
SELECT 
  ROW_NUMBER() OVER() as customer_id,
  name,
  email,
  phone,
  address,
  ssn,
  credit_card,
  date_of_birth,
  salary,
  department,
  CURRENT_TIMESTAMP() as created_at,
  'active' as status
FROM UNNEST([
  STRUCT(
    'John Smith' as name,
    'john.smith@email.com' as email,
    '555-123-4567' as phone,
    '123 Main Street, New York, NY 10001' as address,
    '123-45-6789' as ssn,
    '4532-1234-5678-9012' as credit_card,
    DATE '1985-03-15' as date_of_birth,
    75000 as salary,
    'Engineering' as department
  ),
  STRUCT(
    'Sarah Johnson',
    'sarah.johnson@company.com',
    '555-987-6543',
    '456 Oak Avenue, Los Angeles, CA 90210',
    '987-65-4321',
    '5555-4444-3333-2222',
    DATE '1990-07-22',
    85000,
    'Marketing'
  ),
  STRUCT(
    'Michael Brown',
    'mike.brown@example.org',
    '555-456-7890',
    '789 Pine Road, Chicago, IL 60601',
    '456-78-9123',
    '4111-1111-1111-1111',
    DATE '1988-11-08',
    95000,
    'Finance'
  ),
  STRUCT(
    'Emily Davis',
    'emily.davis@test.net',
    '555-234-5678',
    '321 Elm Street, Houston, TX 77001',
    '789-12-3456',
    '3782-822463-10005',
    DATE '1992-01-30',
    68000,
    'HR'
  ),
  STRUCT(
    'David Wilson',
    'david.wilson@demo.com',
    '555-345-6789',
    '654 Birch Lane, Phoenix, AZ 85001',
    '321-65-4987',
    '6011-1111-1111-1117',
    DATE '1987-09-12',
    72000,
    'Operations'
  )
]) as t
"

# Create staging table (for processed/masked data)
echo "Creating staging table..."
bq mk --table $PROJECT_ID:$DATASET_ID.staging \
  customer_id:INTEGER,name:STRING,email:STRING,phone:STRING,address:STRING,ssn:STRING,credit_card:STRING,date_of_birth:DATE,salary:INTEGER,department:STRING,created_at:TIMESTAMP,status:STRING,dlp_job_id:STRING,processing_timestamp:TIMESTAMP

# Create native table (final clean data)
echo "Creating native table..."
bq mk --table $PROJECT_ID:$DATASET_ID.native \
  customer_id:INTEGER,name:STRING,email:STRING,phone:STRING,address:STRING,ssn:STRING,credit_card:STRING,date_of_birth:DATE,salary:INTEGER,department:STRING,created_at:TIMESTAMP,status:STRING,data_classification:STRING,sensitivity_score:FLOAT,last_updated:TIMESTAMP

# Create a view for reporting
echo "Creating reporting view..."
bq query --use_legacy_sql=false "
CREATE OR REPLACE VIEW \`$PROJECT_ID.$DATASET_ID.customer_summary_view\` AS
SELECT 
  department,
  COUNT(*) as employee_count,
  AVG(salary) as avg_salary,
  MIN(date_of_birth) as oldest_employee_birth_date,
  MAX(date_of_birth) as youngest_employee_birth_date,
  COUNT(DISTINCT SUBSTR(phone, 1, 3)) as unique_area_codes
FROM \`$PROJECT_ID.$DATASET_ID.staging_input\`
GROUP BY department
ORDER BY employee_count DESC
"

# Create metadata summary table
echo "Creating metadata summary table..."
bq query --use_legacy_sql=false "
CREATE OR REPLACE TABLE \`$PROJECT_ID.$DATASET_ID.metadata_analysis_results\` AS
SELECT 
  'initialization' as analysis_type,
  CURRENT_TIMESTAMP() as analysis_timestamp,
  'Dataset created with sample data' as notes,
  0 as tables_analyzed,
  0 as sensitive_columns_found
"

# Verify data creation
echo "Verifying data creation..."
echo "Tables in dataset:"
bq ls $PROJECT_ID:$DATASET_ID

echo ""
echo "Sample data from staging_input:"
bq query --use_legacy_sql=false --max_rows=3 "
SELECT customer_id, name, email, phone, department
FROM \`$PROJECT_ID.$DATASET_ID.staging_input\`
LIMIT 3
"

echo ""
echo "View data:"
bq query --use_legacy_sql=false "
SELECT * FROM \`$PROJECT_ID.$DATASET_ID.customer_summary_view\`
"

echo "Step 2 complete! BigQuery dataset and test data created."