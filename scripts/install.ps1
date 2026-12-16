# Windows PowerShell 5.1 or PowerShell 7. No elevation or service required.
param(
    [ValidateSet('install','update','check','rollback','uninstall')]
    [string]$Action = 'install',
    [ValidatePattern('^v[0-9]+\.[0-9]+\.[0-9]+$')]
    [string]$Version
)
$ErrorActionPreference = 'Stop'
if ($args.Count -or ($Version -and $Action -notin 'install','update')) { throw 'Unexpected arguments.' }
$arch = $env:PROCESSOR_ARCHITEW6432
if (!$arch) { $arch = $env:PROCESSOR_ARCHITECTURE }
switch ($arch) {
    'ARM64' { $asset = 'routebench-windows-arm64.exe' }
    'AMD64' { $asset = 'routebench-windows-amd64.exe' }
    default { throw 'Expected Windows on x86-64 or ARM64.' }
}
function Fetch {
    & curl.exe -qfsS --proto '=https' --proto-redir '=https' --connect-timeout 15 --max-time 180 @args
    if ($LASTEXITCODE) { throw "Download failed: curl exit $LASTEXITCODE" }
}
function Digest($path) { (Get-FileHash -LiteralPath $path -Algorithm SHA256).Hash }
$releases = 'https://github.com/AbyssSkb/RouteBench/releases'
$dir = Join-Path $env:LOCALAPPDATA 'RouteBench'
$exe = Join-Path $dir 'routebench.exe'
$receipt = Join-Path $dir '.routebench-current'
$previous = Join-Path $dir '.routebench-previous'
$backup = Join-Path $dir '.routebench-backup.exe'
if ($Action -eq 'install') { [void][IO.Directory]::CreateDirectory($dir) }
if (![IO.Directory]::Exists($dir)) { throw 'Not installed.' }
$lock = [IO.FileStream]::new((Join-Path $dir '.routebench-lock'), 'OpenOrCreate', 'ReadWrite', 'None', 1, 'DeleteOnClose')
$tmp = Join-Path $dir ([IO.Path]::GetRandomFileName())
try {
    $current = $null
    if (Test-Path -LiteralPath $exe) {
        if (![IO.File]::Exists($receipt)) { throw "Unmanaged installation: $exe" }
        $current, $hash = [IO.File]::ReadAllText($receipt).Trim().Split(' ')
        if ((Digest $exe) -ne $hash) { throw 'Installed binary has changed; refusing to replace or delete it.' }
    } elseif ($Action -ne 'install' -or [IO.File]::Exists($receipt)) { throw 'No managed installation found.' }
    if ($Action -eq 'uninstall') {
        foreach ($file in $exe, $receipt, $previous, $backup) { [IO.File]::Delete($file) }
        Write-Output "Removed $exe"
        return
    }
    if ($Action -eq 'rollback') {
        if (![IO.File]::Exists($previous)) { throw 'No previous version.' }
        $Version, $expected = [IO.File]::ReadAllText($previous).Trim().Split(' ')
        [IO.File]::Copy($backup, $tmp)
    } else {
        if (!$Version) {
            $url = Fetch -o $tmp -w '%{redirect_url}' "$releases/latest"
            if ($url -notmatch ('^' + [regex]::Escape($releases) + '/tag/(v[0-9]+\.[0-9]+\.[0-9]+)$')) { throw 'Cannot resolve the latest stable release.' }
            $Version = $Matches[1]
        }
        if ($Action -eq 'check') { Write-Output "Installed: $current  Latest: $Version"; return }
        if ($current -eq $Version) { Write-Output "Already installed: $current"; return }
        if ($current -and $Action -ne 'update') { throw 'Use update to change versions.' }
        $base = "$releases/download/$Version"
        $sums = Fetch -L "$base/SHA256SUMS"
        $lines = @($sums -match ('^[a-f0-9]{64}\s+' + [regex]::Escape($asset) + '$'))
        if ($lines.Count -ne 1) { throw 'Missing or ambiguous release checksum.' }
        $expected = $lines[0].Substring(0,64)
        Fetch -L "$base/$asset" -o $tmp
    }
    if ((Digest $tmp) -ne $expected) { throw 'SHA-256 mismatch.' }
    if ($current) {
        [IO.File]::Replace($tmp, $exe, $backup)
        [IO.File]::Copy($receipt, $previous, $true)
    } else { [IO.File]::Move($tmp, $exe) }
    [IO.File]::WriteAllText($receipt, "$Version $expected")
    Write-Output "RouteBench ${Version}: $exe"
} finally {
    $lock.Dispose()
    [IO.File]::Delete($tmp)
    if ($Action -eq 'uninstall' -and ![IO.Directory]::GetFileSystemEntries($dir).Length) { [IO.Directory]::Delete($dir) }
}
