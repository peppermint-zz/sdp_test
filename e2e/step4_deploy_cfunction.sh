# Step 4: Deploy Cloud Function
# ==============================

echo "Creating Cloud Function deployment files..."

# Create requirements.txt
cat > requirements.txt << 'EOF'
google-cloud-dlp==3.12.0
google-cloud-bigquery==3.11.4
functions-framework==3.4.0
EOF

# Create .gcloudignore to exclude unnecessary files
cat > .gcloudignore << 'EOF'
.git/
.gitignore
README.md
*.pyc
__pycache__/
.pytest_cache/
.coverage
.tox/
EOF

# Save the Cloud Function code to main.py
# (Copy the Python code from the previous artifact into main.py)

echo "Deploying Cloud Function..."
gcloud functions deploy process-sdp-pipeline \
    --gen2 \
    --runtime=python39 \
    --region=$REGION \
    --source=. \
    --entry-point=process_sdp_pipeline \
    --trigger=http \
    --allow-unauthenticated \
    --memory=1Gi \
    --timeout=540s \
    --service-account=data-pipeline-sa@$PROJECT_ID.iam.gserviceaccount.com \
    --set-env-vars="PROJECT_ID=$PROJECT_ID"

# Wait for deployment to complete
echo "Waiting for function deployment to complete..."
sleep 30

# Get function URL
FUNCTION_URL=$(gcloud functions describe process-sdp-pipeline --region=$REGION --format="value(serviceConfig.uri)")
echo "Function deployed successfully!"
echo "Function URL: $FUNCTION_URL"

# Test the function
echo ""
echo "Testing the Cloud Function..."
curl -X POST "$FUNCTION_URL" \
  -H "Content-Type: application/json" \
  -d "{
    \"project_id\": \"$PROJECT_ID\",
    \"dataset_id\": \"$DATASET_ID\",
    \"source_table\": \"staging_input\",
    \"target_table\": \"staging\"
  }" | jq '.'

echo ""
echo "Step 4 complete! Cloud Function deployed and tested."