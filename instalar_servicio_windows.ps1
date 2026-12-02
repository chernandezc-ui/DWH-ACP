<#
.SYNOPSIS
    Registra ACP Platform (Backend FastAPI + Runner ETL con Scheduler) para arranque
    automático en Windows:
      - Con permisos de Administrador: tarea del sistema (SYSTEM, al encender Windows).
      - Sin permisos de Administrador (-ModoUsuario o detección automática): tarea
        del usuario actual al iniciar sesión (o acceso directo en la carpeta Inicio
        del usuario si TI restringe Task Scheduler), sin ventanas .bat abiertas.

.EXAMPLE
    .\instalar_servicio_windows.ps1
    .\instalar_servicio_windows.ps1 -ModoUsuario
    .\instalar_servicio_windows.ps1 -Desinstalar
#>
[CmdletBinding()]
param(
    [string]$NombreTarea = "ACP_DataWarehouse_Platform",
    [switch]$ModoUsuario,
    [switch]$Desinstalar
)

$ErrorActionPreference = "Stop"
$Raiz = Split-Path -Parent $MyInvocation.MyCommand.Path
$PythonVenv = Join-Path $Raiz ".venv\Scripts\python.exe"
$PythonwVenv = Join-Path $Raiz ".venv\Scripts\pythonw.exe"
$ScriptStart = Join-Path $Raiz "acp_start.py"
$StartupDir = [Environment]::GetFolderPath("Startup")
$StartupVbs = Join-Path $StartupDir "$NombreTarea.vbs"

$EsAdmin = ([Security.Principal.WindowsPrincipal] `
    [Security.Principal.WindowsIdentity]::GetCurrent() `
).IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)

if ($Desinstalar) {
    if (Get-ScheduledTask -TaskName $NombreTarea -ErrorAction SilentlyContinue) {
        Stop-ScheduledTask -TaskName $NombreTarea -ErrorAction SilentlyContinue
        Unregister-ScheduledTask -TaskName $NombreTarea -Confirm:$false
        Write-Host "[OK] Tarea '$NombreTarea' desinstalada." -ForegroundColor Green
    }
    if (Test-Path $StartupVbs) {
        Remove-Item $StartupVbs -Force
        Write-Host "[OK] Arranque de usuario '$StartupVbs' eliminado." -ForegroundColor Green
    }
    exit 0
}

if (-not (Test-Path $PythonVenv)) {
    throw "No se encontró el entorno virtual en '$PythonVenv'. Ejecuta primero: python instalar.py"
}

$Ejecutable = if (Test-Path $PythonwVenv) { $PythonwVenv } else { $PythonVenv }
$UsarModoSistema = $EsAdmin -and (-not $ModoUsuario)

$Action = New-ScheduledTaskAction `
    -Execute $Ejecutable `
    -Argument "`"$ScriptStart`" --sin-interaccion" `
    -WorkingDirectory $Raiz

$Settings = New-ScheduledTaskSettingsSet `
    -AllowStartIfOnBatteries `
    -DontStopIfGoingOnBatteries `
    -StartWhenAvailable `
    -ExecutionTimeLimit ([TimeSpan]::Zero) `
    -RestartCount 999 `
    -RestartInterval (New-TimeSpan -Minutes 1) `
    -MultipleInstances IgnoreNew

if ($UsarModoSistema) {
    $Trigger = New-ScheduledTaskTrigger -AtStartup
    $Principal = New-ScheduledTaskPrincipal `
        -UserId "SYSTEM" `
        -LogonType ServiceAccount `
        -RunLevel Highest

    Register-ScheduledTask `
        -TaskName $NombreTarea `
        -Action $Action `
        -Trigger $Trigger `
        -Settings $Settings `
        -Principal $Principal `
        -Description "ACP Data Warehouse: Backend FastAPI + Runner ETL + Task Scheduler integrado (Always-On)." `
        -Force | Out-Null

    Write-Host "[OK] Tarea de sistema '$NombreTarea' registrada (SYSTEM / AtStartup)." -ForegroundColor Green
    Write-Host "     Iniciar ahora: Start-ScheduledTask -TaskName '$NombreTarea'" -ForegroundColor Cyan
    exit 0
}

# Modo usuario estándar (sin requerir Administrador)
Write-Host "[INFO] Sin permisos de Administrador — usando modo usuario ($env:USERNAME)." -ForegroundColor Yellow
try {
    $Trigger = New-ScheduledTaskTrigger -AtLogOn -User $env:USERNAME
    $Principal = New-ScheduledTaskPrincipal `
        -UserId $env:USERNAME `
        -LogonType Interactive `
        -RunLevel Limited

    Register-ScheduledTask `
        -TaskName $NombreTarea `
        -Action $Action `
        -Trigger $Trigger `
        -Settings $Settings `
        -Principal $Principal `
        -Description "ACP Data Warehouse (Usuario): Backend FastAPI + Runner ETL + Task Scheduler." `
        -Force | Out-Null

    Write-Host "[OK] Tarea de usuario '$NombreTarea' registrada (al iniciar sesión, sin admin)." -ForegroundColor Green
    Write-Host "     Iniciar ahora: Start-ScheduledTask -TaskName '$NombreTarea'" -ForegroundColor Cyan
    exit 0
} catch {
    Write-Host "[WARN] Task Scheduler restringido por política de TI; configurando carpeta Inicio del usuario..." -ForegroundColor Yellow
    $VbsContent = @"
Set WshShell = CreateObject("WScript.Shell")
WshShell.CurrentDirectory = "$Raiz"
WshShell.Run """$Ejecutable"" ""$ScriptStart"" --sin-interaccion", 0, False
"@
    Set-Content -Path $StartupVbs -Value $VbsContent -Encoding ASCII
    Write-Host "[OK] Arranque automático creado en: $StartupVbs" -ForegroundColor Green
    Write-Host "     Iniciar ahora en segundo plano: wscript `"$StartupVbs`"" -ForegroundColor Cyan
}
