# =====================================================================
# M3-C6: Deploying a job with the Databricks REST APIs (curl)
# Run ONE STEP AT A TIME: select a step's lines and press F8 in VS Code,
# or paste them into the PowerShell terminal.
# =====================================================================

# ---- Step 0: settings (edit these three lines) ----------------------
$DatabricksHost = "https://adb-7405605199275291.11.azuredatabricks.net"
$User           = "dhirajkumar@dkailabs.onmicrosoft.com"
$NotebookDir    = "D:\test\module1"     # contains 01_bronze.py, 02_silver.py, 03_gold.py
$Folder         = "/Users/$User/dp750-api-demo"

# ---- Step 1: read the token without showing it ----------------------
$secure = Read-Host "Paste your Databricks token" -AsSecureString
$env:DATABRICKS_TOKEN = [Runtime.InteropServices.Marshal]::PtrToStringAuto(
    [Runtime.InteropServices.Marshal]::SecureStringToBSTR($secure))
$Auth = "Authorization: Bearer $env:DATABRICKS_TOKEN"

# Quick check: list a few jobs (JSON out)
curl.exe -s "$DatabricksHost/api/2.2/jobs/list?limit=3" -H $Auth

# ---- Step 2: Workspace API - create the target folder ---------------
(Get-Content mkdirs.template.json) -replace '__FOLDER__', $Folder | Set-Content mkdirs.json
curl.exe -s -X POST "$DatabricksHost/api/2.0/workspace/mkdirs" -H $Auth --data "@mkdirs.json"

# ---- Step 3: Workspace API - import the three notebooks -------------
foreach ($nb in "01_bronze", "02_silver", "03_gold") {
    curl.exe -s -X POST "$DatabricksHost/api/2.0/workspace/import" -H $Auth `
        -F "path=$Folder/$nb" -F "format=SOURCE" -F "language=PYTHON" -F "overwrite=true" `
        -F "content=@$NotebookDir\$nb.py"
    Write-Host "Imported $nb"
}

# ---- Step 4: Jobs API - create the job ------------------------------
(Get-Content job_create.template.json) -replace '__FOLDER__', $Folder | Set-Content job_create.json
$created = curl.exe -s -X POST "$DatabricksHost/api/2.2/jobs/create" -H $Auth --data "@job_create.json"
$created
$JobId = ($created | ConvertFrom-Json).job_id
Write-Host "Created job $JobId"

# ---- Step 5: Jobs API - update the job (add a timeout and a tag) ----
(Get-Content job_update.template.json) -replace '__JOB_ID__', $JobId | Set-Content job_update.json
curl.exe -s -X POST "$DatabricksHost/api/2.2/jobs/update" -H $Auth --data "@job_update.json"

# ---- Step 6 (optional): Jobs API - start a run ----------------------
(Get-Content run_now.template.json) -replace '__JOB_ID__', $JobId | Set-Content run_now.json
curl.exe -s -X POST "$DatabricksHost/api/2.2/jobs/run-now" -H $Auth --data "@run_now.json"

# ---- Cleanup (off camera, after recording) --------------------------
# (Get-Content run_now.template.json) -replace '__JOB_ID__', $JobId | Set-Content delete_job.json
# curl.exe -s -X POST "$DatabricksHost/api/2.2/jobs/delete" -H $Auth --data "@delete_job.json"
# Remove-Item Env:\DATABRICKS_TOKEN
