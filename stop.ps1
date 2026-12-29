<#
Stop script.
Provides implementation and supporting behavior for the project.
#>
$ErrorActionPreference = "Stop"

Push-Location $PSScriptRoot
try {
    & bash deploy/stop.sh
    if ($LASTEXITCODE -ne 0) {
        throw "No se pudieron detener los contenedores (código $LASTEXITCODE)."
    }
}
finally {
    Pop-Location
}
