@echo off
REM Build Docker image for file-upload
docker build -t cre-v11 . 
REM Tag Docker image for Google Cloud registry
docker tag  cre-v11 YOUR_GCP_REGION-docker.pkg.dev/YOUR_GCP_PROJECT_ID/YOUR_REPO/YOUR_IMAGE
REM Push Docker image to Google Cloud registry
docker push YOUR_GCP_REGION-docker.pkg.dev/YOUR_GCP_PROJECT_ID/YOUR_REPO/YOUR_IMAGE
echo 
pause


