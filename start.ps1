<#
Start script.
Provides implementation and supporting behavior for the project.
#>
param(
    [switch]$Rebuild
)

$ErrorActionPreference = "Stop"

$secretPath = Join-Path $PSScriptRoot ".env.local"
$secret = $env:SDCAL_AUTH_SECRET

if ([string]::IsNullOrWhiteSpace($secret)) {
    if (Test-Path $secretPath) {
        $secret = (Get-Content -Raw $secretPath).Trim()
    }
    else {
        $random = [System.Security.Cryptography.RandomNumberGenerator]::Create()
        try {
            $bytes = New-Object byte[] 48
            $random.GetBytes($bytes)
            $secret = [Convert]::ToBase64String($bytes)
        }
        finally {
            $random.Dispose()
        }
        Set-Content -Path $secretPath -Value $secret -NoNewline -Encoding ascii
    }
}

if ($secret.Length -lt 32) {
    throw "SDCAL_AUTH_SECRET debe tener al menos 32 caracteres. Revisa .env.local o la variable de entorno."
}

$previousSkipBuild = $env:SDCAL_SKIP_BUILD
if ($Rebuild) {
    $env:SDCAL_SKIP_BUILD = "0"
    Write-Host "Se construiran las imagenes desde el codigo actual (con cache de Docker)."
}
elseif ([string]::IsNullOrWhiteSpace($env:SDCAL_SKIP_BUILD)) {
    $imagePrefix = $env:SDCAL_NATIVE_IMAGE
    if ([string]::IsNullOrWhiteSpace($imagePrefix)) {
        $imagePrefix = "sdcal-native:local"
    }

    $imagesExist = $true
    foreach ($suffix in @("-replica", "-api")) {
        & docker image inspect "$imagePrefix$suffix" *> $null
        if ($LASTEXITCODE -ne 0) {
            $imagesExist = $false
        }
    }
    $env:SDCAL_SKIP_BUILD = if ($imagesExist) { "1" } else { "0" }
    if ($imagesExist) {
        Write-Host "Se reutilizaran las imagenes Docker existentes."
    }
    else {
        Write-Host "Falta alguna imagen; se construiran las imagenes (con cache de Docker)."
    }
}

$previousAuthSecret = $env:SDCAL_AUTH_SECRET
$previousWslEnv = $env:WSLENV
$forwardedVariables = @("SDCAL_AUTH_SECRET", "SDCAL_SKIP_BUILD", "SDCAL_NATIVE_IMAGE")
$wslEnvEntries = @($previousWslEnv -split ":" | Where-Object {
    $_ -and $_ -notmatch '^(SDCAL_AUTH_SECRET|SDCAL_SKIP_BUILD|SDCAL_NATIVE_IMAGE)(?:/.*)?$'
})
$wslEnvEntries += $forwardedVariables | ForEach-Object { "$_/u" }
$env:SDCAL_AUTH_SECRET = $secret
$env:WSLENV = $wslEnvEntries -join ":"
try {
    Push-Location $PSScriptRoot
    try {
        & bash deploy/up-native.sh
        if ($LASTEXITCODE -ne 0) {
            throw "El despliegue no pudo iniciarse (exit code $LASTEXITCODE)."
        }
    }
    finally {
        Pop-Location
    }
}
finally {
    foreach ($entry in @(
        @{ Name = "SDCAL_AUTH_SECRET"; Value = $previousAuthSecret },
        @{ Name = "WSLENV"; Value = $previousWslEnv },
        @{ Name = "SDCAL_SKIP_BUILD"; Value = $previousSkipBuild }
    )) {
        if ($null -eq $entry.Value) {
            Remove-Item "Env:$($entry.Name)" -ErrorAction SilentlyContinue
        }
        else {
            Set-Item "Env:$($entry.Name)" -Value $entry.Value
        }
    }
}
