# One-time Windows helper setup (Spark needs a Hadoop winutils shim and a local-FS shim on Windows).
# Compiles two tiny dev-only helpers from source in tools\ - no downloaded binaries.
# Requires: JDK 17+ (javac, jar) and the .NET Framework C# compiler that ships with Windows.
$ErrorActionPreference = "Stop"
$root = Split-Path $PSScriptRoot -Parent
Set-Location $root

New-Item -ItemType Directory -Force .tools\hadoop\bin, .tools\winfs\classes | Out-Null
$csc = "$env:WINDIR\Microsoft.NET\Framework64\v4.0.30319\csc.exe"
& $csc /nologo /out:.tools\hadoop\bin\winutils.exe tools\winutils_stub.cs

$javaHome = $env:JAVA_HOME
if (-not $javaHome -or -not (Test-Path $javaHome)) {
    $javaHome = (Get-ChildItem "C:\Program Files\Java\jdk-*" | Sort-Object Name -Descending | Select-Object -First 1).FullName
}
& "$javaHome\bin\javac.exe" --release 17 -cp ".venv\Lib\site-packages\pyspark\jars\*" -d .tools\winfs\classes tools\winfs\WindowsLocalFileSystem.java
& "$javaHome\bin\jar.exe" cf .tools\winfs\winfs.jar -C .tools\winfs\classes .
Write-Host "Windows helpers ready in .tools\"
