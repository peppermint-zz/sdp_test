# Step 1: Project Setup and API Enablement
# ==========================================

# Set your project variables (REPLACE WITH YOUR VALUES)
export PROJECT_ID="clean-respect-233409"
export REGION="us-central1"
export ZONE="us-central1-a"

echo "Setting up project: $PROJECT_ID in region: $REGION"

# Set the default project
gcloud config set project $PROJECT_ID
gcloud config set compute/region $REGION
gcloud config set compute/zone $ZONE

# Enable required APIs
echo "Enabling APIs..."
gcloud services enable bigquery.googleapis.com
gcloud services enable dlp.googleapis.com
gcloud services enable cloudfunctions.googleapis.com
gcloud services enable composer.googleapis.com
gcloud services enable storage.googleapis.com
gcloud services enable cloudbuild.googleapis.com

# Verify APIs are enabled
echo "Verifying enabled APIs..."
gcloud services list --enabled --filter="name:(bigquery OR dlp OR cloudfunctions OR composer)"

# Create a service account for the pipeline
echo "Creating service account..."
gcloud iam service-accounts create data-pipeline-sa \
    --display-name="Data Pipeline Service Account" \
    --description="Service account for DLP and BigQuery operations"

# Grant necessary permissions
echo "Granting permissions..."
gcloud projects add-iam-policy-binding $PROJECT_ID \
    --member="serviceAccount:data-pipeline-sa@$PROJECT_ID.iam.gserviceaccount.com" \
    --role="roles/bigquery.dataEditor"

gcloud projects add-iam-policy-binding $PROJECT_ID \
    --member="serviceAccount:data-pipeline-sa@$PROJECT_ID.iam.gserviceaccount.com" \
    --role="roles/bigquery.jobUser"

gcloud projects add-iam-policy-binding $PROJECT_ID \
    --member="serviceAccount:data-pipeline-sa@$PROJECT_ID.iam.gserviceaccount.com" \
    --role="roles/dlp.user"

gcloud projects add-iam-policy-binding $PROJECT_ID \
    --member="serviceAccount:data-pipeline-sa@$PROJECT_ID.iam.gserviceaccount.com" \
    --role="roles/dlp.reader"

echo "Step 1 complete! Project setup and APIs enabled."
