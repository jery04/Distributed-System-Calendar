<#
Reset script.
Provides implementation and supporting behavior for the project.
#>
$ErrorActionPreference = "Stop"

$confirmation = Read-Host "Esto eliminara permanentemente los datos del calendario. Escribe BORRAR para continuar"
if ($confirmation -cne "BORRAR") {
    Write-Host "Operacion cancelada; no se borraron datos."
    exit 0
}

Push-Location $PSScriptRoot
try {
    & bash deploy/down.sh
    if ($LASTEXITCODE -ne 0) {
        throw "No se pudieron borrar los datos (código $LASTEXITCODE)."
    }
}
finally {
    Pop-Location
}

$secretPath = Join-Path $PSScriptRoot ".env.local"
if (Test-Path $secretPath) {
    Remove-Item -LiteralPath $secretPath -Force
}

$secretsDir = Join-Path $PSScriptRoot "deploy\.secrets"
if (Test-Path $secretsDir) {
    Remove-Item -LiteralPath $secretsDir -Recurse -Force
}
