$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
$repoUrl = "https://github.com/mdaniyaldev2003-cpu/Secure-E-commerce-CDC-Lakehouse.git"
Set-Location $root

if (-not (Get-Command git -ErrorAction SilentlyContinue)) {
    throw "Git is not installed or is not on PATH."
}

if (-not (Test-Path (Join-Path $root ".git"))) {
    git init
    if ($LASTEXITCODE -ne 0) { throw "git init failed." }
}

git branch -M main
if ($LASTEXITCODE -ne 0) { throw "Could not set local branch to main." }

$remotes = @(git remote)
if ($remotes -contains "origin") {
    git remote set-url origin $repoUrl
} else {
    git remote add origin $repoUrl
}
if ($LASTEXITCODE -ne 0) { throw "Could not configure origin remote." }

# Refuse to publish if sensitive/local data was tracked in an earlier commit.
$alreadyTracked = @(git ls-files | Where-Object {
    $path = $_ -replace '\\', '/'
    (($path -match '(^|/)\.env($|\.)') -and ($path -notmatch '(^|/)\.env\.example$')) -or
    $path -match '(^|/)data/olist/.*\.(csv|zip)$' -or
    $path -match '^storage/(?!.*\.gitkeep$)' -or
    $path -match '\.(pem|key|p12|pfx|parquet|sqlite|db)$'
})
if ($alreadyTracked.Count -gt 0) {
    Write-Host "These private/local files are already tracked:" -ForegroundColor Red
    $alreadyTracked | ForEach-Object { Write-Host "  $_" }
    throw "No push performed. Remove these paths from Git history/index and rotate any credential that was already published."
}

# Stage tracked/untracked source, then explicitly block private/local files.
git add -A
if ($LASTEXITCODE -ne 0) { throw "git add failed." }
$staged = @(git diff --cached --name-only)
$blocked = @($staged | Where-Object {
    $path = $_ -replace '\\', '/'
    (($path -match '(^|/)\.env($|\.)') -and ($path -notmatch '(^|/)\.env\.example$')) -or
    $path -match '(^|/)data/olist/.*\.(csv|zip)$' -or
    $path -match '^storage/(?!.*\.gitkeep$)' -or
    $path -match '(^|/)\.pyc$' -or
    $path -match '(^|/)__pycache__/' -or
    $path -match '\.(pem|key|p12|pfx|parquet|sqlite|db)$'
})
if ($blocked.Count -gt 0) {
    Write-Host "Blocked local/private files:" -ForegroundColor Red
    $blocked | ForEach-Object { Write-Host "  $_" }
    throw "Remove the listed files from the Git index before publishing. No push was performed."
}

Write-Host "Files staged for GitHub:" -ForegroundColor Cyan
git status --short

# Commit only when there are staged changes.
git diff --cached --quiet
if ($LASTEXITCODE -eq 0) {
    Write-Host "No new staged changes. Checking remote push anyway." -ForegroundColor Yellow
} else {
    git commit -m "Add CDC lakehouse implementation and orchestration"
    if ($LASTEXITCODE -ne 0) { throw "git commit failed." }
}

git push -u origin main
if ($LASTEXITCODE -ne 0) {
    throw "Push failed. Do not use --force. If GitHub already contains a README/initial commit, run 'git pull --rebase origin main', resolve any conflicts, then run this script again."
}

Write-Host "Push completed. Repository: https://github.com/mdaniyaldev2003-cpu/Secure-E-commerce-CDC-Lakehouse" -ForegroundColor Green
