param([string]$Device = "Vulkan1")
$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
New-Item -ItemType Directory -Force runtime | Out-Null
function Get-VerifiedArtifact($Url, $Path, $Sha) {
    if (!(Test-Path -LiteralPath $Path)) {
        curl.exe -fsSL --retry 3 $Url -o $Path
        if ($LASTEXITCODE -ne 0) { throw "Download failed: $Path" }
    }
    if ((Get-FileHash -LiteralPath $Path -Algorithm SHA256).Hash -ne $Sha) {
        throw "SHA-256 mismatch: $Path"
    }
}
Get-VerifiedArtifact 'https://github.com/ggml-org/llama.cpp/releases/download/b13712/llama-b13712-bin-win-vulkan-x64.zip' 'runtime/server.zip' 'af10159ab94a14ed420f0b47107d6e912bf9385e6729e8991a0d27692c9e865b'
Get-VerifiedArtifact 'https://huggingface.co/Qwen/Qwen2.5-3B-Instruct-GGUF/resolve/7dabda4d13d513e3e842b20f0d435c732f172cbe/qwen2.5-3b-instruct-q4_k_m.gguf' 'runtime/model3.gguf' '626b4a6678b86442240e33df819e00132d3ba7dddfe1cdc4fbb18e0a9615c62d'
if (!(Test-Path -LiteralPath 'runtime/server/llama-server.exe')) {
    Expand-Archive runtime/server.zip -DestinationPath runtime/server
}
$exe = ".\runtime\server\llama-server.exe"
& $exe --list-devices
if ($Device -eq 'list') { exit }
& $exe -m runtime/model3.gguf --alias qwen2.5-3b-instruct-q4_k_m --host 127.0.0.1 --port 18088 -c 8192 -np 1 -ngl 99 --device $Device --split-mode none --no-webui --no-cache-prompt