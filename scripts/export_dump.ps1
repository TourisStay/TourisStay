# Dump the TourisStay database for teammates (same behaviour as export_dump.sh).
#
#   powershell -ExecutionPolicy Bypass -File scripts\export_dump.ps1
#
# Writes data\exports\datapath_<YYYYMMDD_HHMM>.dump, .dump.sha256 and
# .manifest.json, plus data\exports\README.txt. The staging schema is left
# out. Read-only: the database is not modified. Only POSTGRES_USER and
# POSTGRES_DB are read from .env; the password is never read or printed.
#
# pg_dump writes to a file inside the container (-f) and the file is copied
# out with docker cp: piping binary output through PowerShell corrupts it.

$ErrorActionPreference = 'Stop'
Set-StrictMode -Version 3

$Container      = 'datapath'
$TmpInContainer = '/tmp/datapath.dump'
$Root           = Split-Path -Parent $PSScriptRoot
$EnvFile        = Join-Path $Root '.env'
$OutDir         = Join-Path $Root 'data\exports'
$Utf8NoBom      = New-Object System.Text.UTF8Encoding($false)
[Console]::OutputEncoding = $Utf8NoBom

function Stop-WithError([string]$Message) {
    [Console]::Error.WriteLine("ERROR $Message")
    exit 1
}

function Get-EnvValue([string]$Key) {
    $value = $null
    foreach ($line in [IO.File]::ReadAllLines($EnvFile)) {
        if ($line -match "^\s*$Key\s*=(.*)$") {
            $value = $Matches[1].Trim()
            if ($value -match '^"(.*)"$' -or $value -match "^'(.*)'$") { $value = $Matches[1] }
        }
    }
    return $value
}

function Invoke-Native([string]$What, [scriptblock]$Command) {
    & $Command
    if ($LASTEXITCODE -ne 0) { throw "$What failed (exit code $LASTEXITCODE)" }
}

if (-not (Test-Path $EnvFile)) { Stop-WithError ".env not found in $Root (copy .env.example to .env)." }
$PgUser = Get-EnvValue 'POSTGRES_USER'
$PgDb   = Get-EnvValue 'POSTGRES_DB'
if (-not $PgUser -or -not $PgDb) { Stop-WithError 'POSTGRES_USER and POSTGRES_DB must be set in .env.' }

$state = $null
try {
    $state = (& docker inspect -f '{{.State.Status}} {{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' $Container 2>$null)
} catch { $state = $null }
if ($LASTEXITCODE -ne 0) { $state = $null }
if ("$state".Trim() -ne 'running healthy') {
    $shown = if ($state) { "$state".Trim() } else { 'not found' }
    [Console]::Error.WriteLine("ERROR container '$Container' is not running and healthy (state: $shown).")
    [Console]::Error.WriteLine('Start it with:  docker compose up -d db')
    exit 1
}

$Stamp    = Get-Date -Format 'yyyyMMdd_HHmm'
$Name     = "datapath_$Stamp.dump"
$Dump     = Join-Path $OutDir $Name
$ShaFile  = "$Dump.sha256"
$Manifest = Join-Path $OutDir "datapath_$Stamp.manifest.json"
$Readme   = Join-Path $OutDir 'README.txt'
if (Test-Path $Dump) { Stop-WithError "$Dump already exists; wait a minute and run again." }

function Remove-TempInContainer {
    try { & docker exec $Container rm -f $TmpInContainer 2>$null | Out-Null } catch { }
}

try {
    Write-Output "dumping database '$PgDb' (staging schema excluded) ..."
    Invoke-Native 'pg_dump' { docker exec $Container pg_dump -U $PgUser -d $PgDb -Fc --no-owner --exclude-schema=staging -f $TmpInContainer }
    New-Item -ItemType Directory -Force $OutDir | Out-Null
    Invoke-Native 'docker cp' { docker cp -q "${Container}:$TmpInContainer" $Dump }
    Remove-TempInContainer

    $Size = (Get-Item $Dump).Length
    $Sha  = (Get-FileHash $Dump -Algorithm SHA256).Hash.ToLowerInvariant()
    [IO.File]::WriteAllText($ShaFile, "$Sha  $Name`n", $Utf8NoBom)

    $Image   = (& docker inspect -f '{{.Config.Image}}' $Container).Trim()
    $Created = (Get-Date).ToString('yyyy-MM-ddTHH:mm:ssK')
    $Sql     = [IO.File]::ReadAllText((Join-Path $Root 'scripts\export_manifest.sql'))
    $OutputEncoding = $Utf8NoBom
    $lines = $Sql | & docker exec -i $Container psql -X -q -U $PgUser -d $PgDb `
        -v "created_at=$Created" -v "dump_file=$Name" -v "dump_size=$Size" `
        -v "sha256=$Sha" -v "image=$Image"
    if ($LASTEXITCODE -ne 0 -or -not $lines) { throw 'could not build the manifest' }
    [IO.File]::WriteAllText($Manifest, ((@($lines) -join "`n") + "`n"), $Utf8NoBom)

    Copy-Item (Join-Path $Root 'scripts\exports_README.txt') $Readme -Force
}
catch {
    Remove-TempInContainer
    foreach ($f in @($Dump, $ShaFile, $Manifest)) { if (Test-Path $f) { Remove-Item $f -Force } }
    Stop-WithError "$($_.Exception.Message)"
}

Write-Output 'written:'
foreach ($f in @($Dump, $ShaFile, $Manifest, $Readme)) {
    Write-Output ('  {0,-80} {1,14} bytes' -f $f, (Get-Item $f).Length)
}
