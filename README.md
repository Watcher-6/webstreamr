<div align="center">

<img src="https://emojiapi.dev/api/v1/spider_web/256.png" width="96" alt="WebStreamr logo">

# WebStreamr

**Stremio & Nuvio add-on that provides HTTP streams from streaming websites.**

[![Version](https://img.shields.io/github/package-json/v/Watcher-6/webstreamr?color=10b981&label=version)](https://github.com/Watcher-6/webstreamr/blob/main/package.json)
[![Tests](https://github.com/Watcher-6/webstreamr/actions/workflows/tests.yml/badge.svg)](https://github.com/Watcher-6/webstreamr/actions/workflows/tests.yml)
[![License](https://img.shields.io/github/license/Watcher-6/webstreamr?color=047857)](LICENSE.txt)
[![Upstream](https://img.shields.io/badge/fork%20of-webstreamr%2Fwebstreamr-555)](https://github.com/webstreamr/webstreamr)

</div>

---

> [!TIP]
> HTTP streams have limitations. For the best experience, use a Debrid service with WebStreamr as fallback.
> [TorBox](https://torbox.app/subscription?referral=3c97fcae-1f83-45c3-95e1-f7880bb18294) is working very well.

## Contents

- [Features](#features)
- [Quick start](#quick-start)
- [Install page](#install-page)
- [Supported languages & sources](#supported-languages--sources)
- [What's new in this fork](#whats-new-in-this-fork)
- [Self-hosting](#self-hosting)
- [How caching works](#how-caching-works)
- [How failures are handled](#how-failures-are-handled)
- [Health endpoint](#health-endpoint)
- [Environment variables](#environment-variables)
- [MediaFlow Proxy](#mediaflow-proxy)
- [Known issues / limitations](#known-issues--limitations)

## Features

- 🎬 Movies and series, looked up by IMDb or TMDB id
- 🌍 17 languages from 40 sources, plus a multi-language group
- 🧩 37 file hoster extractors, each one can be switched off per user
- 📺 Works in **Stremio** and **Nuvio**
- 🎚️ Per-user options: languages, excluded resolutions, disabled extractors, error display, external URLs
- 🛡️ Optional [MediaFlow Proxy](#mediaflow-proxy) for IP-locked hosters and [FlareSolverr](#flaresolverr_endpoint) for Cloudflare-protected sites
- ⚡ **Response cache**: a title watched in the last hour is answered instantly, without checking the sources again
- ⚡ **Partial response cache**: incomplete answers (still-loading or failed sources) are served immediately while slow sources finish in the background
- 🧯 **Per-host circuit breaker** with half-open recovery: hosts that keep failing are quarantined, then probed with a single request before being trusted again
- ⏱️ **Adaptive per-host timeout**: each host's timeout tracks its observed latency (EMA), bounded between 3 s and 15 s
- 🔁 **Retry with backoff** on transient network errors and HTTP 5xx
- 🔗 **Request coalescing**: concurrent requests for the same title share a single resolution
- ❤️ **`/health` endpoint**: exposes circuit-breaker state for Docker, Kubernetes, and monitoring
- ⏱️ Optional response deadline: answer quickly with what is ready, let slow sources finish in the background
- 💾 Persistent SQLite caches that survive restarts

## Quick start

Build the image straight from this fork and run it:

```shell
docker build -t webstreamr https://github.com/Watcher-6/webstreamr.git#main
docker run -d --name webstreamr -p 51547:51546 \
  -e TMDB_ACCESS_TOKEN="YOUR_TOKEN" \
  -e CACHE_DIR=/cache \
  -v webstreamr-cache:/cache \
  webstreamr
