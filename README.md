# Starlette disconnect lab

This lab exercises Starlette's request and response lifecycle with a synthetic, in-process ASGI client. The checks cover an interrupted request body, middleware disconnect handling, streaming cleanup and exception responses. The inverted check exits with code 1 when Starlette raises the expected client-disconnect exception.

## Source and requirements

Use Python 3.11 or later and a clean Git checkout of [Kludex/starlette](https://github.com/Kludex/starlette) at the commit in PIN.txt. Run the lab with your Python environment's AnyIO, typing extensions and pytest dependencies from requirements.txt already installed. The lab runs without a listening server.

This [source commit](https://github.com/Kludex/starlette/commit/2745bbc5afa2f8ce900d290bedca2bc5d3f3cfe8) declares Starlette 1.10.0. The [1.10.0 release](https://github.com/Kludex/starlette/releases/tag/1.10.0) uses the preceding commit. Use the exact checkout to reproduce this study. Starlette is distributed separately under its [BSD 3-Clause license](https://github.com/Kludex/starlette/blob/2745bbc5afa2f8ce900d290bedca2bc5d3f3cfe8/LICENSE.md), copyright Encode OSS Ltd.

## Run locally

From this lab directory, point STARLETTE_SOURCE at the root of the pinned checkout and put that checkout first on the Python import path.

```sh
export STARLETTE_SOURCE=/path/to/starlette
export PYTHONPATH="$STARLETTE_SOURCE"
export PYTHONDONTWRITEBYTECODE=1
python -B disconnect_lab.py
python -B -m pytest -q -p no:cacheprovider
```

For PowerShell, set the same environment variables before running the Python commands.

```powershell
$env:STARLETTE_SOURCE = 'C:/path/to/starlette'
$env:PYTHONPATH = $env:STARLETTE_SOURCE
$env:PYTHONDONTWRITEBYTECODE = '1'
```
