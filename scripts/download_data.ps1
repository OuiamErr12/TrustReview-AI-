# Version PowerShell de download_data.sh (même résultat, même échantillon).
# Usage : powershell -ExecutionPolicy Bypass -File scripts\download_data.ps1 [-TargetTotal 1000000] [-Cutoff 2023-01-01]
param(
  [int]$TargetTotal = 1000000,
  [string]$Cutoff = "2023-01-01"
)
$ErrorActionPreference = "Stop"
Set-Location (Join-Path $PSScriptRoot "..")

$FakeUrl = "https://osf.io/download/3vds7/"
$FakeSha256 = "ea03422988824bc917b5f7217e3867e27b597c647d5261adfae73cd7a85e1e1a"
$FakeFile = "data/landing/fake_reviews/fake_reviews_dataset.csv"

New-Item -ItemType Directory -Force (Split-Path $FakeFile) | Out-Null
if (-not (Test-Path $FakeFile)) {
  Write-Host "Téléchargement du Fake Reviews Dataset..."
  Invoke-WebRequest -Uri $FakeUrl -OutFile $FakeFile -UseBasicParsing
}
$actual = (Get-FileHash -Algorithm SHA256 $FakeFile).Hash.ToLower()
if ($actual -ne $FakeSha256) { throw "Empreinte SHA-256 inattendue : $actual" }
Write-Host "Fake Reviews Dataset OK (sha256 $actual)"

python -u scripts/sample_amazon.py --target-total $TargetTotal --cutoff $Cutoff
if ($LASTEXITCODE -ne 0) { throw "Échantillonnage Amazon en échec" }
