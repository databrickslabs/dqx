param(
    [Parameter(Position = 0)]
    [string]$Task,
    [string]$Profile,
    [string]$Target,
    [switch]$Release,
    [string]$AppName = 'dqx-studio',
    [switch]$Force,
    [string[]]$BundleVars = @()
)

$ErrorActionPreference = 'Stop'

if ($Task -ne 'app-deploy') {
    throw 'Supported target: app-deploy'
}
if ($Release) {
    if ($Target -and $Target -ne 'release') {
        throw '-Release cannot be combined with a different -Target.'
    }
    $Target = 'release'
}
if ([string]::IsNullOrWhiteSpace($Profile) -or [string]::IsNullOrWhiteSpace($Target)) {
    throw 'Usage: ./make.ps1 app-deploy -Profile <databricks-profile> (-Target <bundle-target> | -Release) [-Force] [-BundleVars name=value,...]'
}
if (-not (Get-Command databricks -ErrorAction SilentlyContinue)) {
    throw "Databricks CLI not found on PATH. Install it from https://docs.databricks.com/dev-tools/cli/install.html"
}

$cliVersionOutput = (& databricks --version) -join "`n"
if ($LASTEXITCODE -ne 0 -or $cliVersionOutput -notmatch '(\d+\.\d+\.\d+)') {
    throw 'Could not read the Databricks CLI version.'
}
$cliVersion = [version]$Matches[1]
if ($cliVersion -lt [version]'1.17.0') {
    throw "Databricks CLI v$cliVersion is too old; v1.17.0 or later is required for DQX Studio deployment."
}
if ($Target -ne 'release' -and -not (Get-Command uv -ErrorAction SilentlyContinue)) {
    throw 'uv not found on PATH. Install uv before building DQX Studio from source.'
}

$bundleArgs = @('-p', $Profile, '-t', $Target)
# The deploy below unbinds the Studio 0.1.2 Lakebase role whenever it is still in
# bundle state, so it can confirm the required legacy_lakebase_role_unbound variable.
$variableArgs = @('--var', 'legacy_lakebase_role_unbound=true')
foreach ($variable in $BundleVars) {
    $variableArgs += @('--var', $variable)
}
if ($PSBoundParameters.ContainsKey('AppName')) {
    $variableArgs += @('--var', "app_name=$AppName")
}

$previousFrozen = $env:UV_FROZEN
$previousBuildConstraint = $env:UV_BUILD_CONSTRAINT
$locationPushed = $false

try {
    Push-Location (Join-Path $PSScriptRoot 'app')
    $locationPushed = $true
    if ($Target -ne 'release') {
        $env:UV_FROZEN = '1'
        $env:UV_BUILD_CONSTRAINT = '.build-constraints.txt'
        & uv run --exact --all-extras python scripts/build_app.py
        if ($LASTEXITCODE -ne 0) { throw 'DQX Studio build failed.' }
    }

    # One-time move off the bundle-managed Lakebase role (Studio <= 0.1.2). With the
    # overlay declaring the old role, bundle summary shows an id for app_sp only when it
    # is still in bundle state; then unbind it, which forgets the role without dropping
    # it. Other installs skip the unbind. See app/scripts/legacy_lakebase_role.yml.
    Copy-Item -Path 'scripts/legacy_lakebase_role.yml' -Destination 'target.legacy-lakebase-role.yml'
    try {
        $summaryJson = (& databricks bundle summary @bundleArgs --force-pull -o json @variableArgs) -join "`n"
        if ($LASTEXITCODE -ne 0) { throw 'DQX Studio bundle summary failed.' }
        $legacyRole = (ConvertFrom-Json $summaryJson).resources.postgres_roles.app_sp
        if ($legacyRole -and $legacyRole.id) {
            Write-Host 'Unbinding the Studio 0.1.2 Lakebase role from bundle state (the role itself is kept)'
            & databricks bundle deployment unbind app_sp @bundleArgs @variableArgs
            if ($LASTEXITCODE -ne 0) { throw 'DQX Studio Lakebase role unbind failed.' }
        }
    }
    finally {
        Remove-Item -Path 'target.legacy-lakebase-role.yml' -ErrorAction SilentlyContinue
    }

    $deployArgs = @('bundle', 'deploy') + $bundleArgs
    if ($Force) { $deployArgs += '--force' }
    $deployArgs += $variableArgs
    & databricks @deployArgs
    if ($LASTEXITCODE -ne 0) { throw 'DQX Studio bundle deploy failed.' }

    & databricks bundle run dqx-studio @bundleArgs @variableArgs
    if ($LASTEXITCODE -ne 0) { throw 'DQX Studio bundle run failed.' }
}
finally {
    try {
        if ($locationPushed) { Pop-Location }
    }
    finally {
        if ($null -eq $previousFrozen) { Remove-Item Env:UV_FROZEN -ErrorAction SilentlyContinue }
        else { $env:UV_FROZEN = $previousFrozen }
        if ($null -eq $previousBuildConstraint) { Remove-Item Env:UV_BUILD_CONSTRAINT -ErrorAction SilentlyContinue }
        else { $env:UV_BUILD_CONSTRAINT = $previousBuildConstraint }
    }
}
