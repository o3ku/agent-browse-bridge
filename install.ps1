# agent-bridge installer (Windows, PowerShell 5.1+). No Node needed.
#
#   irm https://raw.githubusercontent.com/o3ku/agent-browse-bridge/main/install.ps1 | iex      (download + run)
#   one-off download source:  .\install.ps1 -Repo owner/repo  (or $env:AGENT_BRIDGE_REPO)
#                downloads that repo's release this once; self-update always follows o3ku/agent-browse-bridge
#   .\install.ps1                                                                                   (inside an unzipped Release)
#   .\install.ps1 -Uninstall                                                                        (remove autostart)
#
# What it does, in order (each step is skipped when already done, so it is safe to re-run):
#   0. if an agent-bridge is already running, ask whether to stop it first (-Force: stop without asking)
#   1. put the files in one place (default %LOCALAPPDATA%\agent-bridge; -Dir to choose)
#   2. (extension driver, the default) point at the bundled extension/ folder; pairing is MANUAL:
#      load it unpacked, fill the hub address in its options page, click Pair/Connect, then confirm
#      in the hub console. An unpaired extension never auto-connects.
#      (-Driver browse instead: make sure browse.exe + the Browse extension/relay are up)
#   4. config.yaml (copy of config.yaml.example; token generated; console opened to finish setup)
#   5. autostart at logon (AgentBridge.vbs in the Startup folder)
#   6. start the hub now
param(
  [string]$Dir = (Join-Path $env:LOCALAPPDATA 'agent-bridge'),
  [string]$Version = '',
  [string]$Repo = $(if ($env:AGENT_BRIDGE_REPO) { $env:AGENT_BRIDGE_REPO } else { 'o3ku/agent-browse-bridge' }),
  # extension (default) = the hub's own MV3 extension (extension/ in the zip, load-unpacked; pairing is
  # manual: options page -> fill hub address -> click Pair/Connect -> confirm in the console; an unpaired
  # extension never auto-connects). browse = Browse relay + the Chrome Web Store extension.
  [ValidateSet('browse','extension')][string]$Driver = 'extension',
  [switch]$Uninstall,
  [switch]$NoStart,
  [switch]$NoOpen,       # do not open the console/guide page at the end (also $env:AGENT_BRIDGE_NO_OPEN=1)
  [switch]$Open,         # open the console/guide page even on an upgrade/re-run (default: first install only)
  [switch]$NoAutostart,   # everything except the Startup-folder entry (tests, second installs)
  [switch]$Force          # stop a running agent-bridge without asking (non-interactive)
)
if ($Repo -notmatch '^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$') { Write-Host "  -Repo must be owner/repo" -ForegroundColor Red; exit 1 }
$ErrorActionPreference = 'Stop'
[Net.ServicePointManager]::SecurityProtocol = [Net.SecurityProtocolType]::Tls12

function Say($msg) { Write-Host "  $msg" }
function Step($n, $title) { Write-Host ""; Write-Host "[$n] $title" -ForegroundColor Cyan }
function Fail($msg) { Write-Host ""; Write-Host "  $msg" -ForegroundColor Red; exit 1 }
# Delete a file/tree by literal path via .NET, never the PowerShell provider: Remove-Item
# mis-resolves 8.3 short names in %TEMP% (e.g. C:\Users\ATOM~1.DEL\... for atom.DELL) and
# dies with "An object at the specified path C:\Users\ATOM~1.DEL does not exist", and -Path
# also treats []/*/? in a path as wildcards. [IO.*] takes the path literally, short names included.
function Remove-Tree($path) {
  if ([IO.Directory]::Exists($path)) { [IO.Directory]::Delete($path, $true) }
  elseif ([IO.File]::Exists($path)) { [IO.File]::Delete($path) }
}

# ---------------------------------------------------------------- locate the files we ship
$here = if ($PSScriptRoot) { $PSScriptRoot } else { (Get-Location).Path }
function Has-Files($d) { (Test-Path (Join-Path $d 'agent-bridge.exe')) -and (Test-Path (Join-Path $d 'page')) -and (Test-Path (Join-Path $d 'public')) }
# A folder that already holds the files is a source ONLY when it is a different folder than $Dir: running
# `irm | iex` from inside the install dir must still download the release (otherwise "already there" keeps
# the old page/ and public/ — which is how a 0.3.5 exe ended up serving a 0.2.x console page).
$src = if ((Has-Files $here) -and ($here.TrimEnd('\') -ne $Dir.TrimEnd('\'))) { $here } else { $null }
# An existing config.yaml means upgrade/re-run: the end-of-install page opening is first-install only
# (re-opening the console on every upgrade is noise), unless -Open asks for it.
$hadConfig = Test-Path (Join-Path $Dir 'config.yaml')
# the config template ships as config.yaml.example (repo layout); older zips named it config.yaml
function Template-In($d) { foreach ($n in 'config.yaml.example','config.yaml') { $p = Join-Path $d $n; if (Test-Path $p) { return $p } }; return $null }

if ($Uninstall) {
  Step 1 'Removing the logon autostart'
  $startup = [Environment]::GetFolderPath('Startup')
  foreach ($f in 'AgentBridge.vbs','agent-bridge-root.txt','helium-exe.txt','hub-cmd.txt') {
    $p = Join-Path $startup $f; if (Test-Path -LiteralPath $p) { Remove-Tree $p; Say "removed $p" }
  }
  Get-CimInstance Win32_Process | Where-Object { $_.Name -eq 'agent-bridge.exe' } | ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }
  Write-Host ""; Write-Host "  Uninstalled. Files in $Dir were left in place (delete by hand if you want)." -ForegroundColor Yellow
  exit 0
}
# ---------------------------------------------------------------- 0. a running install must stop first
# Its exe/page/public are about to be replaced; on Windows a running exe cannot be overwritten. Stop the whole
# agent-bridge tree (supervisor + --hub) after the user agrees (-Force skips the question).
$live = @(Get-CimInstance Win32_Process | Where-Object { $_.Name -eq 'agent-bridge.exe' })
if ($live.Count -gt 0) {
  $pids = ($live | ForEach-Object { $_.ProcessId }) -join ', '
  Write-Host ""
  Write-Host "  agent-bridge is running (pid $pids) - its exe/page/public are about to be replaced." -ForegroundColor Yellow
  $go = [bool]$Force
  if (-not $Force) {
    $ans = 'n'
    try { $ans = Read-Host "  Stop it and continue? [Y/n]" } catch { $ans = 'n' }
    if ($null -eq $ans) { $ans = 'n' }
    $ans = $ans.Trim()
    $go = ($ans -eq '') -or ($ans -match '^(y|yes)')
  }
  if (-not $go) { Write-Host "  Kept running - nothing was changed." -ForegroundColor Yellow; exit 1 }
  foreach ($p in $live) { Stop-Process -Id $p.ProcessId -Force -ErrorAction SilentlyContinue }
  for ($i = 0; $i -lt 20; $i++) {
    if (-not (Get-CimInstance Win32_Process | Where-Object { $_.Name -eq 'agent-bridge.exe' })) { break }
    Start-Sleep -Milliseconds 300
  }
  Say 'stopped'
}

Write-Host "agent-bridge installer" -ForegroundColor White
if (-not $src) {
  if (-not $Version) {
    try { $Version = (Invoke-RestMethod -UseBasicParsing -Headers @{ 'User-Agent' = 'agent-bridge-install' } "https://api.github.com/repos/$Repo/releases/latest").tag_name.TrimStart('v') }
    catch { Fail "Could not ask GitHub for the latest release ($($_.Exception.Message)). Download the zip yourself and run install.ps1 from inside it, or pass -Version 0.2.4" }
  }
  Step 0 "Downloading agent-bridge $Version from GitHub Releases"
  $zip = Join-Path $env:TEMP "agent-bridge-$Version-windows-x86_64.zip"
  $url = "https://github.com/$Repo/releases/download/v$Version/agent-bridge-$Version-windows-x86_64.zip"
  Invoke-WebRequest -UseBasicParsing -Uri $url -OutFile $zip
  # Unique staging dir per run: nothing pre-existing to delete (deleting a fixed
  # %TEMP%\agent-bridge-<ver> is what broke on 8.3 short-name TEMP paths), and a
  # leftover from a crashed run can never poison this one.
  $src = Join-Path $env:TEMP ("agent-bridge-$Version-" + [Guid]::NewGuid().ToString('N').Substring(0, 8))
  [IO.Directory]::CreateDirectory($src) | Out-Null
  # Not Expand-Archive -Force: that calls ZipFile.ExtractToDirectory(src, dst, overwrite), a 3-arg
  # overload missing from .NET Framework (Windows PowerShell 5.1) -> "Cannot find an overload ...
  # argument count: 3". $src was just recreated empty, so the 2-arg overload (everywhere) suffices.
  try {
    Add-Type -AssemblyName System.IO.Compression.FileSystem -ErrorAction Stop
    [System.IO.Compression.ZipFile]::ExtractToDirectory($zip, $src)
  } catch {
    # Fresh unique dir for the fallback too; best-effort cleanup of the failed one.
    try { Remove-Tree $src } catch { }
    $src = Join-Path $env:TEMP ("agent-bridge-$Version-" + [Guid]::NewGuid().ToString('N').Substring(0, 8))
    [IO.Directory]::CreateDirectory($src) | Out-Null
    Expand-Archive -LiteralPath $zip -DestinationPath $src
  }
  Say "unzipped to $src"
}

# ---------------------------------------------------------------- 1. files in one place
Step 1 "Installing files to $Dir  (-Dir to change)"
if ($src -ne $Dir) {
  New-Item -ItemType Directory -Path $Dir -Force | Out-Null
  foreach ($item in 'agent-bridge.exe','page','public','extension','AgentBridge.vbs') {
    $from = Join-Path $src $item; $to = Join-Path $Dir $item
    # extension/ ships since 0.3.67 (issue #4); an older zip is not incomplete, it just has none.
    if ($item -eq 'extension' -and -not (Test-Path $from)) { Say "note: this Release has no extension/ folder (pre-0.3.67)"; continue }
    if (-not (Test-Path $from)) { Fail "missing $item next to install.ps1 (not a complete Release zip?)" }
    # Directories: copy CONTENTS (*), not the folder itself. Copy-Item <dir> <existing dir> -Recurse nests it as
    # <existing dir><dir> and leaves the old files in place — that is how page/ and public/ never got updated.
    if (Test-Path $from -PathType Container) {
      New-Item -ItemType Directory -Path $to -Force | Out-Null
      Get-ChildItem -LiteralPath $from -Force | ForEach-Object { Copy-Item -LiteralPath $_.FullName -Destination $to -Recurse -Force }
      foreach ($nest in 'page','public','extension') { $n = Join-Path $to $nest; if (Test-Path -LiteralPath $n) { Remove-Tree $n } }   # leftovers from older runs
    } else { Copy-Item -LiteralPath $from -Destination $to -Force }
  }
  $tpl = Template-In $src
  if (-not $tpl) { Fail "missing config.yaml.example next to install.ps1 (not a complete Release zip?)" }
  Copy-Item $tpl (Join-Path $Dir 'config.yaml.example') -Force   # always land as .example; a real config.yaml is never overwritten
  Say "copied"
} else { Say "already there" }
$exe = Join-Path $Dir 'agent-bridge.exe'

if ($Driver -eq 'extension') {
  Step 2 'dedicated extension (driver: extension)'
  Say "skipping browse.exe and the Chrome Web Store extension: the hub drives the browser through its own extension."
  Say "1) unzip: the extension/ folder next to agent-bridge.exe"
  Say "2) Edge/Vivaldi: extensions page -> developer mode -> Load unpacked -> that folder"
  Say "3) config.yaml: driver: extension (nodes appear only after extension pairing is confirmed in the console)"
  Say "4) MANUAL pairing (an unpaired extension never auto-connects): open the extension options page,"
  Say "   fill in the hub address and click Pair/Connect (配对/连接), then confirm the pending card in the"
  Say "   hub console main view top (or Settings -> 专用扩展); node name defaults to"
  Say "   <product>-<COMPUTERNAME lowercase>, e.g. vivaldi-$($env:COMPUTERNAME.ToLower())"
  $browse = $null
} else {
# ---------------------------------------------------------------- 2. browse.exe
Step 2 'browse.exe (the bridge to your browser)'
function Find-Browse {
  $c = Get-Command browse -ErrorAction SilentlyContinue
  if ($c) { return $c.Source }
  $p = Join-Path $env:USERPROFILE '.local\bin\browse.exe'
  if (Test-Path $p) { return $p }
  return $null
}
$browse = Find-Browse
if ($browse) { Say "found $browse"; Say (& $browse version 2>$null) }
else {
  Say "not found: running the official installer (https://opencode.ai/browse/install.ps1)"
  # --no-setup: only the binary; the extension pairing is our step 3 (the installer's own `browse install`
  # would otherwise try to configure every AI agent it finds on this machine).
  & ([scriptblock]::Create((Invoke-WebRequest -UseBasicParsing 'https://opencode.ai/browse/install.ps1').Content)) --no-setup
  $browse = Find-Browse
  if (-not $browse) { Fail "browse.exe still not found after the installer. Install it by hand: in PowerShell run  irm https://opencode.ai/browse/install.ps1 | iex  then re-run this script." }
  Say "installed $browse"
}

# ---------------------------------------------------------------- 3. extension + relay
Step 3 'browse extension + relay'
$status = $null
try { $status = (& $browse status --json 2>$null) -join "`n" | ConvertFrom-Json } catch { $status = $null }
$store = 'https://chromewebstore.google.com/detail/mfnicocicmmlkpjnaffgihfjhdgjkdjg'
if ($status -and $status.extension.connected -and $status.extension.browserConnected) {
  $names = @($status.extension.browsers | ForEach-Object { "$($_.name) ($($_.tabs) tabs)" })
  Say ("extension connected: " + ($names -join ', '))
  Say "relay $($status.relay.endpoint)"
} else {
  Say "the browse extension is NOT connected to a browser yet."
  Say "1) Add it to Edge/Chrome/Helium from the Chrome Web Store (the page is opening now):"
  Say "     $store"
  try { Start-Process $store } catch { Say "could not open the store page ($($_.Exception.Message)) - open it by hand: $store" }
  Say "2) Keep that browser open. Waiting up to 180 s for the extension to pair..."
  & $browse install --agent none --no-open --wait-seconds 180 --no-modify-path
  try { $status = (& $browse status --json 2>$null) -join "`n" | ConvertFrom-Json } catch {}
  if (-not ($status -and $status.extension.connected)) {
    Write-Host ""
    Write-Host "  Still not connected. The hub will start anyway and retry; once the extension shows as paired," -ForegroundColor Yellow
    Write-Host "  run:  browse status   and reload the console." -ForegroundColor Yellow
  } else { Say "extension connected" }
}

}

# ---------------------------------------------------------------- 4. config
Step 4 'config.yaml'
$cfg = Join-Path $Dir 'config.yaml'
if (-not (Test-Path $cfg)) {
  $token = -join ((1..32) | ForEach-Object { 'abcdefghijklmnopqrstuvwxyz0123456789'[(Get-Random -Maximum 36)] })
  $text = Get-Content (Join-Path $Dir 'config.yaml.example') -Raw -Encoding UTF8
  # a fixed token (the example leaves it commented = a new random one at every start, which would break the
  # console bookmark and any MCP config); append it under `web:` so the YAML stays valid whatever the example says
  $text = $text -replace '(?m)^(\s*)#\s*token:\s*<[^>]*>.*$', "`$1token: $token"
  if ($text -notmatch '(?m)^\s*token:\s*\S') { $text = $text -replace '(?m)^web:\s*$', "web:`n  token: $token" }
  [IO.File]::WriteAllText($cfg, $text, (New-Object Text.UTF8Encoding $false))   # no BOM: serde_yaml reads the first key fine either way, but keep it clean
  Say "created config.yaml (console token generated)"
} else { Say "kept existing config.yaml" }
if ($Driver -eq 'extension' -and ((Get-Content $cfg -Raw) -notmatch '(?m)^\s*driver:')) {
  Add-Content $cfg "`ndriver: extension   # the hub's own extension (see Settings -> 专用扩展 in the console)"
  Say "config.yaml: driver: extension"
}
# Self-update is fixed to upstream: strip any stale web.releaseRepo left by
# an old fork install, whatever this run downloads from.
$cfgText = Get-Content $cfg -Raw -Encoding UTF8
$stripped = $cfgText -replace '(?m)^[ \t]*releaseRepo:.*\r?\n?', ''
if ($stripped -ne $cfgText) {
  [IO.File]::WriteAllText($cfg, $stripped, (New-Object Text.UTF8Encoding $false))
  Say "removed web.releaseRepo from config.yaml (self-update is fixed to o3ku/agent-browse-bridge)"
}
if ($Repo -ne 'o3ku/agent-browse-bridge') { Say "note: downloading from $Repo this once; self-update still follows o3ku/agent-browse-bridge" }
$token = ((Select-String -Path $cfg -Pattern '^\s*token:\s*(\S+)' | Select-Object -First 1).Matches.Groups[1].Value)
$port = ((Select-String -Path $cfg -Pattern '^\s*port:\s*(\d+)' | Select-Object -First 1).Matches.Groups[1].Value)
if (-not $port) { $port = '3220' }

# ---------------------------------------------------------------- 5. autostart
$hubCmd = Join-Path $Dir 'hub-cmd.txt'
if (-not (Test-Path $hubCmd)) { Set-Content -Path $hubCmd -Value '' -Encoding ASCII }   # empty = supervisor spawns itself --hub
Step 5 'Logon autostart'
$startup = [Environment]::GetFolderPath('Startup')
$rootFile = Join-Path $startup 'agent-bridge-root.txt'
$existing = if (Test-Path $rootFile) { (Get-Content $rootFile -First 1).Trim() } else { '' }
# a valid install = the exe at the root (Release layout) or under scripts\ (a git checkout, which the VBS also accepts)
function Is-Install($d) { (Test-Path (Join-Path $d 'agent-bridge.exe')) -or (Test-Path (Join-Path $d 'scripts\agent-bridge.exe')) }
$elsewhere = $existing -and ($existing.TrimEnd('\') -ne $Dir.TrimEnd('\')) -and (Is-Install $existing)
if ($NoAutostart) { Say "skipped (-NoAutostart)" }
elseif ($elsewhere) {
  # another install already owns the logon slot: leave it alone, tell the user which one wins
  Write-Host "  another install is set to start at logon: $existing" -ForegroundColor Yellow
  Write-Host "  kept it. To switch to $Dir re-run without -NoAutostart after removing $rootFile, or uninstall that one first." -ForegroundColor Yellow
} else {
  Copy-Item (Join-Path $Dir 'AgentBridge.vbs') (Join-Path $startup 'AgentBridge.vbs') -Force
  Set-Content -Path $rootFile -Value "$Dir`r`n" -Encoding ASCII
  if ($existing) { Say "re-pointed the logon entry (was $existing)" }
  Say "Startup\AgentBridge.vbs -> $Dir"
}

# ---------------------------------------------------------------- 6. start now
Step 6 'Starting the hub'
$running = Get-CimInstance Win32_Process | Where-Object { $_.Name -eq 'agent-bridge.exe' -and $_.CommandLine -notmatch '--hub' }
if ($running) { Say "already running (pid $($running.ProcessId -join ','))" }
elseif ($NoStart) { Say "skipped (-NoStart)" }
else {
  Start-Process -FilePath $exe -WorkingDirectory $Dir -WindowStyle Hidden
  $ok = $false
  foreach ($i in 1..30) {
    Start-Sleep -Seconds 1
    try { $r = Invoke-RestMethod -UseBasicParsing -Headers @{ Authorization = "Bearer $token" } "http://127.0.0.1:$port/api/health" -TimeoutSec 2; if ($r.ok) { $ok = $true; break } } catch {}
  }
  if ($ok) { Say "hub is up on port $port" } else { Write-Host "  hub did not answer within 30 s; look at $Dir\logs\" -ForegroundColor Yellow }
}

Write-Host ""
Write-Host "  Console:  http://127.0.0.1:$port/#token=$token" -ForegroundColor Green
# Open the guide page (console settings -> dedicated extension for -Driver extension, where the
# three-step guide + "open extension folder" button live; plain console otherwise). First install
# only by default; -Open forces, -NoOpen / $env:AGENT_BRIDGE_NO_OPEN=1 suppresses. An open failure
# (no default browser, locked-down shell) never fails the install - the URL is printed above.
$wantOpen = -not $NoOpen -and $env:AGENT_BRIDGE_NO_OPEN -ne '1' -and ($Open -or -not $hadConfig)
if ($wantOpen -and $NoStart) {
  Say "not opening the console page (-NoStart: the hub is not running yet); open the URL above after starting it"
} elseif ($wantOpen) {
  $escToken = [Uri]::EscapeDataString([string]$token)
  $guide = if ($Driver -eq 'extension') { "http://127.0.0.1:$port/#settings=set-ext&token=$escToken" }
           else { "http://127.0.0.1:$port/#token=$escToken" }
  try {
    Start-Process $guide
    if ($Driver -eq 'extension') { Say "opened the pairing guide: load extension/ unpacked, in its options page fill the hub address and click Pair/Connect, then confirm pairing in the console" }
    else { Say "opened the console" }
  } catch {
    Write-Host "  could not open the console page ($($_.Exception.Message)) - open the URL above by hand" -ForegroundColor Yellow
  }
} elseif ($hadConfig -and -not $Open -and -not $NoOpen) {
  Say "upgrade/re-run: not re-opening the console page (pass -Open to open it)"
}
Write-Host "  (login to hark.com / muse.ai in the browser that has the extension; the hub uses those tabs)" -ForegroundColor Gray
Write-Host ""
