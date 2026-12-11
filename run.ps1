<#
.SYNOPSIS
Opens the Event Hubs receiver and a sender (sample JSON event every few seconds) in two separate windows.

.DESCRIPTION
PowerShell counterpart of run.sh for Windows. The receiver and the sender each get
their own titled PowerShell window, so their output stays separate and each can be
stopped with Ctrl+C in its window. Windows stay open after the process stops so the
output remains readable; close them when done. Set $env:NO_COLOR=1 to disable colors.
If .venv does not exist it is created and requirements.txt is installed.

.PARAMETER SendProtocol
Sender protocol: amqp or https. Defaults to EVENTHUB_PROTOCOL in .env.

.PARAMETER ReceiveProtocol
Receiver protocol: amqp or https (AMQP over WebSockets). Defaults to SendProtocol.

.PARAMETER Interval
Seconds between messages. Default: 5.

.PARAMETER PartitionKey
Partition key for every message; a single key keeps messages in order.
Default: sensor-01. Pass '' for round-robin across partitions.

.PARAMETER Quiet
Hide [DEBUG] lines.

.PARAMETER Duration
Stop both processes automatically after this many seconds (0 = run until Ctrl+C).

.EXAMPLE
.\run.ps1

.EXAMPLE
.\run.ps1 -SendProtocol https -ReceiveProtocol amqp

.EXAMPLE
.\run.ps1 -SendProtocol amqp -ReceiveProtocol https -Interval 2 -Quiet -Duration 60
#>
[CmdletBinding()]
param(
    [ValidateSet('amqp', 'https')]
    [string] $SendProtocol,

    [ValidateSet('amqp', 'https')]
    [string] $ReceiveProtocol,

    [ValidateRange(0.1, 86400)]
    [double] $Interval = 5,

    [AllowEmptyString()]
    [string] $PartitionKey = 'sensor-01',

    [switch] $Quiet,

    [ValidateRange(0, 86400)]
    [int] $Duration = 0
)

$ErrorActionPreference = 'Stop'
$useColor = -not $env:NO_COLOR

function Write-Run([string] $Text, [string] $Color = 'Blue') {
    if ($useColor) { Write-Host "[RUN] $Text" -ForegroundColor $Color } else { Write-Host "[RUN] $Text" }
}

function Find-VenvPython {
    foreach ($candidate in '.venv\Scripts\python.exe', '.venv/bin/python') {
        if (Test-Path $candidate) { return (Resolve-Path $candidate).Path }
    }
}

function ConvertTo-PSLiteral([string] $Value) {
    "'" + ($Value -replace "'", "''") + "'"
}

function Start-ScriptWindow([string] $Title, [string] $Python, [string[]] $Arguments) {
    $argList = ($Arguments | ForEach-Object { ConvertTo-PSLiteral $_ }) -join ' '
    $command = @(
        "`$Host.UI.RawUI.WindowTitle = $(ConvertTo-PSLiteral $Title)"
        "Set-Location -LiteralPath $(ConvertTo-PSLiteral $PSScriptRoot)"
        "& $(ConvertTo-PSLiteral $Python) -u $argList"
    ) -join "`n"
    $encoded = [Convert]::ToBase64String([Text.Encoding]::Unicode.GetBytes($command))
    # -NoExit keeps the window (and its output) open after the script stops or is interrupted with Ctrl+C.
    Start-Process -FilePath $shell -ArgumentList '-NoLogo', '-NoProfile', '-NoExit', '-EncodedCommand', $encoded `
        -WorkingDirectory $PSScriptRoot -PassThru
}

if ($PSVersionTable.PSEdition -eq 'Core' -and -not $IsWindows) {
    throw 'run.ps1 opens Windows console windows; use ./run.sh on Linux/macOS.'
}

$shell = (Get-Process -Id $PID).Path
Push-Location $PSScriptRoot
try {
    if (-not (Test-Path .env)) { throw ".env not found in $PSScriptRoot" }

    $python = Find-VenvPython
    if (-not $python) {
        $basePython = $null
        foreach ($candidate in 'python', 'python3', 'py') {
            if (Get-Command $candidate -ErrorAction SilentlyContinue) {
                & $candidate -c 'import sys' 2>$null
                if ($LASTEXITCODE -eq 0) { $basePython = $candidate; break }
            }
        }
        if (-not $basePython) { throw 'Python 3 not found' }
        Write-Run 'Creating .venv and installing requirements...'
        & $basePython -m venv .venv
        $python = Find-VenvPython
        & $python -m pip install -q -r requirements.txt
        if ($LASTEXITCODE -ne 0) { throw 'pip install failed' }
    }

    # Copy into plain locals: assigning '' to a [ValidateSet] parameter variable throws.
    $sendProto = $SendProtocol
    $receiveProto = if ($ReceiveProtocol) { $ReceiveProtocol } else { $SendProtocol }

    $receiverArgs = @('receiver.py')
    $senderArgs = @('sender.py', '--interval', $Interval.ToString([cultureinfo]::InvariantCulture))
    if ($receiveProto) { $receiverArgs += @('--protocol', $receiveProto) }
    if ($sendProto) { $senderArgs += @('--protocol', $sendProto) }
    if ($PartitionKey) { $senderArgs += @('--partition-key', $PartitionKey) }
    if ($Quiet) { $receiverArgs += '--no-debug'; $senderArgs += '--no-debug' }
    if ($Duration) {
        # Sender stops after the messages that fit in the window; the receiver gets a few extra seconds to drain.
        $senderArgs += @('--count', [string][math]::Max(1, [math]::Floor($Duration / $Interval)))
        $receiverArgs += @('--duration', [string]($Duration + 10))
    }

    $receiveLabel = if ($receiveProto) { $receiveProto } else { 'from .env' }
    $sendLabel = if ($sendProto) { $sendProto } else { 'from .env' }
    $keyLabel = if ($PartitionKey) { $PartitionKey } else { 'none' }

    $receiver = Start-ScriptWindow "Event Hubs Receiver ($receiveLabel)" $python $receiverArgs
    Write-Run "Receiver window opened (protocol: $receiveLabel, PID $($receiver.Id))"

    # The receiver reads from its launch time, so nothing is lost; the pause just lets its window open first.
    Start-Sleep -Seconds 2
    $sender = Start-ScriptWindow "Event Hubs Sender ($sendLabel)" $python $senderArgs
    Write-Run "Sender window opened (protocol: $sendLabel, every ${Interval}s, partition key: $keyLabel, PID $($sender.Id))"

    if ($Duration) {
        Write-Run "Both stop after about $Duration seconds; close the windows when done."
    } else {
        Write-Run 'Press Ctrl+C in each window to stop it, then close the window.'
    }
}
finally {
    Pop-Location
}
