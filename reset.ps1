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
