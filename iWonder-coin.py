#!/usr/bin/env python3
"""iWonder local AI app: multi-provider edition.
Run: python iwonder_gemini_only_v6.py
Open: http://127.0.0.1:8765

The Gemini API key is held in server memory only and cleared on restart unless
supplied through GEMINI_API_KEY. Keep the server bound to localhost.
Provider requests may incur charges.
"""
from __future__ import annotations

import argparse
import json
import hashlib
import logging
import re
import socket
import ipaddress
import time
import html as html_lib
import xml.etree.ElementTree as ET
import os
import threading
import uuid
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.error import HTTPError, URLError
from urllib.parse import urlparse, urlencode, urljoin
from urllib.request import Request, urlopen

APP = "iWonder"
VERSION = "10.4.0"
MAX_BODY = 128 * 1024
APP_DIR = os.path.dirname(os.path.abspath(__file__))
TERMINAL_CWD = APP_DIR
TERMINAL_LOCK = threading.Lock()
LOCK = threading.Lock()
PROVIDER_DEFAULTS = {
    "openai": ("OpenAI", "https://api.openai.com/v1/chat/completions", "gpt-4.1-mini", "openai"),
    "anthropic": ("Anthropic · Claude", "https://api.anthropic.com/v1/messages", "claude-3-7-sonnet-latest", "anthropic"),
    "gemini": ("Gemini · Google", "https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent", "gemini-2.5-flash", "gemini"),
    "groq": ("Groq", "https://api.groq.com/openai/v1/chat/completions", "llama-3.3-70b-versatile", "openai"),
    "mistral": ("Mistral", "https://api.mistral.ai/v1/chat/completions", "mistral-small-latest", "openai"),
    "deepseek": ("DeepSeek", "https://api.deepseek.com/chat/completions", "deepseek-chat", "openai"),
    "xai": ("xAI · Grok", "https://api.x.ai/v1/chat/completions", "grok-3-mini", "openai"),
    "openrouter": ("OpenRouter", "https://openrouter.ai/api/v1/chat/completions", "openai/gpt-4.1-mini", "openai"),
    "together": ("Together AI", "https://api.together.xyz/v1/chat/completions", "meta-llama/Llama-3.3-70B-Instruct-Turbo", "openai"),
    "fireworks": ("Fireworks AI", "https://api.fireworks.ai/inference/v1/chat/completions", "accounts/fireworks/models/llama-v3p3-70b-instruct", "openai"),
    "perplexity": ("Perplexity", "https://api.perplexity.ai/chat/completions", "sonar", "openai"),
}
PROVIDERS = {key: {"name": val[0], "url": val[1], "default_model": val[2], "protocol": val[3]} for key, val in PROVIDER_DEFAULTS.items()}
KEYS: dict[str, str] = {key: os.environ.get(key.upper() + "_API_KEY", "").strip() for key in PROVIDERS}
MODELS = {key: val[2] for key, val in PROVIDER_DEFAULTS.items()}
HISTORY: list[dict] = []
NOTES: list[dict] = []
DEER_RUNS: list[dict] = []
INGESTED: list[dict] = []
PIPELINE_LAST: dict = {}
INGEST_STATS = {"requests": 0, "bytes": 0, "documents": 0, "errors": 0}
HOST_LAST_FETCH: dict[str, float] = {}
INGEST_LOCK = threading.Lock()
MAX_URLS_PER_BATCH = 8
MAX_FETCH_BYTES = 1_000_000
FETCH_TIMEOUT = 8

HTML = r"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>iWonder · Intelligence Organism</title>
<style>
:root{color-scheme:dark;--bg:#0b1020;--panel:#141d32;--line:#293754;--ink:#eef3ff;--muted:#9baac5;--accent:#8ab4ff;--good:#7ee0b1}
*{box-sizing:border-box}body{margin:0;background:radial-gradient(ellipse at top,#182847,var(--bg) 55%);color:var(--ink);font:15px system-ui, sans-serif}
main{max-width:1050px;margin:auto;padding:24px 16px 60px}.top{display:flex;justify-content:space-between;gap:12px;align-items:center;flex-wrap:wrap}
h1{font-size:32px;margin:0;letter-spacing:.04em}.sub,.muted{color:var(--muted)}.pill{border:1px solid var(--line);border-radius:99px;padding:6px 11px;color:var(--good);font-size:12px}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(240px,1fr));gap:14px;margin:20px 0}
.card{background:linear-gradient(145deg,#17243d,#111a2d);border:1px solid var(--line);border-radius:16px;padding:18px;box-shadow:0 10px 30px #0002}
h2{font-size:18px;margin:0 0 12px}label{display:block;color:var(--muted);font-size:13px;margin:10px 0 5px}
input,select,textarea{width:100%;padding:11px;border-radius:10px;border:1px solid var(--line);background:#0c1426;color:var(--ink);font:inherit}
textarea{min-height:115px;resize:vertical}button{border:0;border-radius:10px;background:var(--accent);color:#071225;font-weight:700;padding:11px 15px;margin-top:12px;cursor:pointer}
button.secondary{background:#263753;color:var(--ink);border:1px solid var(--line)}button:disabled{opacity:.5;cursor:wait}
.row{display:flex;gap:10px;flex-wrap:wrap}.row>*{flex:1;min-width:160px}.status{font-size:13px;color:var(--muted);margin-top:8px;white-space:pre-wrap}
.output{white-space:pre-wrap;overflow-wrap:anywhere;line-height:1.55}.item{border-top:1px solid var(--line);padding:12px 0}.tag{font-size:11px;color:var(--accent);text-transform:uppercase;letter-spacing:.08em}
footer{color:var(--muted);font-size:12px;margin-top:22px}
</style></head><body><main>
<div class="top"><div><h1>iWonder</h1><div class="sub">Universal Intelligence Organism · Multi-engine AI + Internet Data Implosion</div></div><div class="pill">● LOCAL HOST · v10.3.0</div></div>
<div class="grid">
<section class="card"><h2>Intelligence engines · 11 providers</h2><p class="muted">Connect any combination of providers. Each provider requires its own API key and may incur charges.</p><div id="engineStatuses" class="grid"><div class="item"><b>OpenAI</b><div id="overview_openai" class="status">Checking...</div></div><div class="item"><b>Anthropic / Claude</b><div id="overview_anthropic" class="status">Checking...</div></div><div class="item"><b>Google Gemini</b><div id="overview_gemini" class="status">Checking...</div></div><div class="item"><b>Groq</b><div id="overview_groq" class="status">Checking...</div></div><div class="item"><b>Mistral</b><div id="overview_mistral" class="status">Checking...</div></div><div class="item"><b>DeepSeek</b><div id="overview_deepseek" class="status">Checking...</div></div><div class="item"><b>xAI / Grok</b><div id="overview_xai" class="status">Checking...</div></div><div class="item"><b>OpenRouter</b><div id="overview_openrouter" class="status">Checking...</div></div><div class="item"><b>Together AI</b><div id="overview_together" class="status">Checking...</div></div><div class="item"><b>Fireworks AI</b><div id="overview_fireworks" class="status">Checking...</div></div><div class="item"><b>Perplexity</b><div id="overview_perplexity" class="status">Checking...</div></div></div></section>
<section class="card"><h2>Connect AI engines</h2><p class="muted">Keys stay in server memory and are never returned to the browser. Blank fields do not overwrite saved keys.</p><div class="item"><b>OpenAI</b><div class="row"><div><label for="key_openai">API key</label><input id="key_openai" type="password" autocomplete="off" placeholder="Paste OpenAI API key"></div><div><label for="model_openai">Model ID</label><input id="model_openai" value="gpt-4.1-mini"></div></div><div id="status_openai" class="status">Checking...</div><button class="secondary" onclick="testProvider('openai')">Test</button><button class="secondary" onclick="clearProvider('openai')">Clear</button></div>
<div class="item"><b>Anthropic / Claude</b><div class="row"><div><label for="key_anthropic">API key</label><input id="key_anthropic" type="password" autocomplete="off" placeholder="Paste Anthropic / Claude API key"></div><div><label for="model_anthropic">Model ID</label><input id="model_anthropic" value="claude-3-7-sonnet-latest"></div></div><div id="status_anthropic" class="status">Checking...</div><button class="secondary" onclick="testProvider('anthropic')">Test</button><button class="secondary" onclick="clearProvider('anthropic')">Clear</button></div>
<div class="item"><b>Google Gemini</b><div class="row"><div><label for="key_gemini">API key</label><input id="key_gemini" type="password" autocomplete="off" placeholder="Paste Google Gemini API key"></div><div><label for="model_gemini">Model ID</label><input id="model_gemini" value="gemini-2.5-flash"></div></div><div id="status_gemini" class="status">Checking...</div><button class="secondary" onclick="testProvider('gemini')">Test</button><button class="secondary" onclick="clearProvider('gemini')">Clear</button></div>
<div class="item"><b>Groq</b><div class="row"><div><label for="key_groq">API key</label><input id="key_groq" type="password" autocomplete="off" placeholder="Paste Groq API key"></div><div><label for="model_groq">Model ID</label><input id="model_groq" value="llama-3.3-70b-versatile"></div></div><div id="status_groq" class="status">Checking...</div><button class="secondary" onclick="testProvider('groq')">Test</button><button class="secondary" onclick="clearProvider('groq')">Clear</button></div>
<div class="item"><b>Mistral</b><div class="row"><div><label for="key_mistral">API key</label><input id="key_mistral" type="password" autocomplete="off" placeholder="Paste Mistral API key"></div><div><label for="model_mistral">Model ID</label><input id="model_mistral" value="mistral-small-latest"></div></div><div id="status_mistral" class="status">Checking...</div><button class="secondary" onclick="testProvider('mistral')">Test</button><button class="secondary" onclick="clearProvider('mistral')">Clear</button></div>
<div class="item"><b>DeepSeek</b><div class="row"><div><label for="key_deepseek">API key</label><input id="key_deepseek" type="password" autocomplete="off" placeholder="Paste DeepSeek API key"></div><div><label for="model_deepseek">Model ID</label><input id="model_deepseek" value="deepseek-chat"></div></div><div id="status_deepseek" class="status">Checking...</div><button class="secondary" onclick="testProvider('deepseek')">Test</button><button class="secondary" onclick="clearProvider('deepseek')">Clear</button></div>
<div class="item"><b>xAI / Grok</b><div class="row"><div><label for="key_xai">API key</label><input id="key_xai" type="password" autocomplete="off" placeholder="Paste xAI / Grok API key"></div><div><label for="model_xai">Model ID</label><input id="model_xai" value="grok-3-mini"></div></div><div id="status_xai" class="status">Checking...</div><button class="secondary" onclick="testProvider('xai')">Test</button><button class="secondary" onclick="clearProvider('xai')">Clear</button></div>
<div class="item"><b>OpenRouter</b><div class="row"><div><label for="key_openrouter">API key</label><input id="key_openrouter" type="password" autocomplete="off" placeholder="Paste OpenRouter API key"></div><div><label for="model_openrouter">Model ID</label><input id="model_openrouter" value="openai/gpt-4.1-mini"></div></div><div id="status_openrouter" class="status">Checking...</div><button class="secondary" onclick="testProvider('openrouter')">Test</button><button class="secondary" onclick="clearProvider('openrouter')">Clear</button></div>
<div class="item"><b>Together AI</b><div class="row"><div><label for="key_together">API key</label><input id="key_together" type="password" autocomplete="off" placeholder="Paste Together AI API key"></div><div><label for="model_together">Model ID</label><input id="model_together" value="meta-llama/Llama-3.3-70B-Instruct-Turbo"></div></div><div id="status_together" class="status">Checking...</div><button class="secondary" onclick="testProvider('together')">Test</button><button class="secondary" onclick="clearProvider('together')">Clear</button></div>
<div class="item"><b>Fireworks AI</b><div class="row"><div><label for="key_fireworks">API key</label><input id="key_fireworks" type="password" autocomplete="off" placeholder="Paste Fireworks AI API key"></div><div><label for="model_fireworks">Model ID</label><input id="model_fireworks" value="accounts/fireworks/models/llama-v3p3-70b-instruct"></div></div><div id="status_fireworks" class="status">Checking...</div><button class="secondary" onclick="testProvider('fireworks')">Test</button><button class="secondary" onclick="clearProvider('fireworks')">Clear</button></div>

<div class="item"><b>Perplexity</b><div class="row"><div><label for="key_perplexity">API key</label><input id="key_perplexity" type="password" autocomplete="off" placeholder="Paste Perplexity API key"></div><div><label for="model_perplexity">Model ID</label><input id="model_perplexity" value="sonar"></div></div><div id="status_perplexity" class="status">Checking...</div><button class="secondary" onclick="testProvider('perplexity')">Test</button><button class="secondary" onclick="clearProvider('perplexity')">Clear</button></div><button onclick="saveKeys()">Save all engine connections</button><div id="configMsg" class="status">Enter one or more provider API keys, then save.</div></section></div>
<section class="card"><h2>Ask iWonder</h2>
<div class="row"><div><label for="engine">Engine</label><select id="engine"><option value="all" selected>All connected engines (parallel)</option><option value="openai">OpenAI</option><option value="anthropic">Anthropic / Claude</option><option value="gemini">Google Gemini</option><option value="groq">Groq</option><option value="mistral">Mistral</option><option value="deepseek">DeepSeek</option><option value="xai">xAI / Grok</option><option value="openrouter">OpenRouter</option><option value="together">Together AI</option><option value="fireworks">Fireworks AI</option><option value="perplexity">Perplexity</option></select></div>
<div><label for="mode">Organism operating mode</label><select id="mode"><option value="integrated">Integrated intelligence</option><option value="research">Research and evidence</option><option value="mathematical">Mathematical reasoning</option><option value="simulation">Simulation and systems modeling</option><option value="communication">Language and communication</option><option value="decision">Decision analysis</option></select></div>
<div><label for="domain">Research domain</label><select id="domain"><option>General intelligence</option><option>Mathematics</option><option>Science</option><option>Biology</option><option>Economics</option><option>Language and communication</option><option>Engineering</option></select></div></div>
<label for="question">Your question</label><textarea id="question" placeholder="Ask iWonder anything..."></textarea>
<button id="askBtn" onclick="ask()">Ask iWonder</button><div id="answer" class="status output">Awaiting your question.</div></section>
<section class="card"><h2>Unified Pipeline Terminal · SHA-256 Merkle</h2>
<p class="muted">Each AI-engine response and the latest Bond Growth Engine scenario are normalized and hashed into leaves. The ordered leaves are combined into one SHA-256 Merkle root for integrity verification.</p>
<div class="row"><button class="secondary" onclick="loadPipeline()">Refresh terminal</button><button class="secondary" onclick="verifyPipeline()">Verify latest root</button></div>
<div id="pipelineStatus" class="status">Waiting for the first multi-engine run.</div>
<label>Merkle root · SHA-256</label><textarea id="merkleRoot" readonly placeholder="Root hash appears after an engine run..."></textarea>
<label>Engine leaf hashes</label><div id="merkleLeaves" class="status output">No pipeline leaves yet.</div>
</section>
<section class="card"><h2>Internet Data Implosion · ingestion core</h2>
<p class="muted">Collect public pages and RSS/Atom feeds into a bounded, searchable local research corpus. This is controlled ingestion—not a traffic flood or an unrestricted crawler.</p>
<label for="ingestUrls">Public URLs (one per line, maximum 8 per batch)</label><textarea id="ingestUrls" placeholder="https://example.org/research
https://example.org/feed.xml"></textarea>
<div class="row"><button id="ingestBtn" onclick="ingest()">Ingest public data</button><button class="secondary" onclick="loadIngest()">Refresh metrics</button></div>
<div id="ingestStatus" class="status">Ready · fetches are size-limited, time-limited, deduplicated, and rate-limited per host.</div>
<div id="ingestMetrics" class="status"></div><div id="ingestDocs" class="status"></div>
</section>
<div class="grid"><section class="card"><h2>Organism systems</h2>
<div class="item"><b>Neural Crown</b><div class="muted">Reasoning and knowledge processing</div></div>
<div class="item"><b>Research Engine</b><div class="muted">Evidence, hypotheses, source discovery</div></div>
<div class="item"><b>Communication Engine</b><div class="muted">Language and expression</div></div>
<div class="item"><b>Memory Core</b><div class="muted">Session history and notes</div></div>
<div class="item"><b>Simulation Lab</b><div class="muted">Scenario modeling and interpretation</div></div>
</section><section class="card"><h2>Session history</h2><div id="history" class="status">No requests yet.</div><button class="secondary" onclick="loadHistory()">Refresh history</button></section></div>
<section class="card"><h2>🦌 Deer Catalyst · Money Engine</h2>
<p class="muted">Press the deer to launch a large-scale financial scenario. Every result here is a mathematical simulation, not money earned, found, or transferred.</p>
<div class="row"><div><label for="seedCash">Starting capital (USD)</label><input id="seedCash" type="number" min="0" step="0.01" value="1000000"></div><div><label for="growthRate">Monthly growth assumption (%)</label><input id="growthRate" type="number" min="-50" max="100" step="0.1" value="2"></div><div><label for="cycles">Cycles (months, max 1000)</label><input id="cycles" type="number" min="1" max="1000" step="1" value="120"></div></div>
<button id="deerBtn" onclick="deerRun()">🦌 Instigate Large Money Simulation</button><div id="deerOutput" class="status output">The deer is waiting to start the scenario.</div>
</section>

<section class="card"><h2>₿ Bitcoin Analytics · Live market data + Merkle-sealed</h2>
<p class="muted">Live BTC market snapshot from CoinGecko: spot price, 24-hour movement, market capitalization, volume, circulating supply, all-time high, and 7-day trend. Refresh to seal the snapshot as a Bitcoin Analytics leaf in the unified SHA-256 Merkle tree.</p>
<div class="row"><button id="btcBtn" onclick="loadBitcoin(true)">Refresh Bitcoin analytics + Merkle root</button><span id="btcUpdated" class="status">Not loaded yet.</span></div>
<div class="grid">
<div class="item"><b>BTC / USD</b><div id="btcPrice" class="output">—</div></div>
<div class="item"><b>24-hour change</b><div id="btcChange" class="output">—</div></div>
<div class="item"><b>Market capitalization</b><div id="btcMarketCap" class="output">—</div></div>
<div class="item"><b>24-hour volume</b><div id="btcVolume" class="output">—</div></div>
<div class="item"><b>Circulating supply</b><div id="btcSupply" class="output">—</div></div>
<div class="item"><b>All-time high</b><div id="btcAth" class="output">—</div></div>
</div>
<label>7-day BTC price trend (USD)</label><svg id="btcChart" viewBox="0 0 900 180" role="img" aria-label="Bitcoin seven-day price trend" style="width:100%;height:auto;background:#0c1426;border:1px solid var(--line);border-radius:10px"><text x="20" y="35" fill="#9baac5">Refresh analytics to load chart</text></svg>
<div id="btcStatus" class="status">Waiting for market data.</div>
</section>

<section class="card"><h2>📈 Bond Growth Engine · Merkle-sealed</h2>
<p class="muted">Run an illustrative bond-growth scenario. Each completed calculation is added as a Bond Growth Engine leaf to the unified SHA-256 Merkle pipeline, updating the root and remaining verifiable.</p>
<div class="row">
<div><label for="bondType">Bond category</label><select id="bondType"><option>U.S. Treasury</option><option>Municipal bond</option><option>Corporate bond</option><option>Bond fund / ETF (simplified yield model)</option></select></div>
<div><label for="bondPrincipal">Starting investment (USD)</label><input id="bondPrincipal" type="number" min="0" step="100" value="10000"></div>
<div><label for="bondYield">Annual yield assumption (%)</label><input id="bondYield" type="number" min="0" max="50" step="0.01" value="4"></div>
</div>
<div class="row">
<div><label for="bondYears">Investment period (years)</label><input id="bondYears" type="number" min="1" max="50" step="1" value="10"></div>
<div><label for="bondMonthly">Monthly contribution (USD)</label><input id="bondMonthly" type="number" min="0" step="25" value="100"></div>
<div><label for="bondFrequency">Compounding assumption</label><select id="bondFrequency"><option value="12">Monthly</option><option value="4">Quarterly</option><option value="2">Semiannual</option><option value="1">Annual</option></select></div>
</div>
<button id="bondBtn" onclick="bondRun()">Calculate, hash, and update Merkle root</button>
<div id="bondOutput" class="status output">Awaiting bond-growth calculation.</div>
</section>

<section class="card" id="linuxTerminal"><h2>⌨ Linux Terminal · In-app</h2>
<p class="muted">Run a limited set of read-only Linux diagnostics inside iWONDER. Commands are executed without a shell, confined to the app folder, and stopped after 5 seconds. Arbitrary scripts, file writes, sudo, and destructive commands are disabled.</p>
<div id="terminalScreen" style="background:#050a12;border:1px solid var(--line);border-radius:12px;padding:14px;min-height:180px;max-height:320px;overflow:auto;color:#b8f5ce;font:13px ui-monospace,monospace;white-space:pre-wrap">iWONDER Linux Console v1
Type help to see supported commands.
$ </div>
<div class="row"><div><label for="terminalCommand">Command</label><input id="terminalCommand" autocomplete="off" spellcheck="false" placeholder="help, pwd, ls -la, uname -a" onkeydown="if(event.key==='Enter')runTerminal()"></div><div style="flex:0 0 auto;min-width:110px"><label>&nbsp;</label><button id="terminalRunBtn" onclick="runTerminal()">Run</button></div></div>
<div id="terminalStatus" class="status">Working directory: app folder</div>
</section>

<section class="card"><h2>iWonder memory notes</h2><label for="note">New note</label><textarea id="note" placeholder="Save a research note..."></textarea><button onclick="saveNote()">Save note</button><div id="notes" class="status"></div></section>
<section class="card"><h2>NeuroReserve · Unified Δ5 → θ → POP → Ω simulation</h2>
<p class="muted">A deterministic, non-clinical software model combining five-layer inputs, threshold/load release, feedback stabilization, phonetic token annotation, and optional scripture references. It does not measure brain activity, infer emotions, diagnose, or represent a neural implant.</p>
<div class="row"><div><label for="layer1">L1 · Direction (0–2)</label><input id="layer1" type="number" min="0" max="2" step="0.01" value="1.32"></div><div><label for="layer2">L2 · State (0–2)</label><input id="layer2" type="number" min="0" max="2" step="0.01" value="0.95"></div><div><label for="layer3">L3 · Interaction (0–2)</label><input id="layer3" type="number" min="0" max="2" step="0.01" value="1.27"></div><div><label for="layer4">L4 · Structure (0–2)</label><input id="layer4" type="number" min="0" max="2" step="0.01" value="1.15"></div><div><label for="layer5">L5 · Intent (0–2)</label><input id="layer5" type="number" min="0" max="2" step="0.01" value="0.88"></div></div>
<div class="row"><div><label for="threshold">θ · Release threshold (0–10)</label><input id="threshold" type="number" min="0.1" max="10" step="0.1" value="4.5"></div><div><label for="decay">Decay rate (0–1)</label><input id="decay" type="number" min="0" max="1" step="0.01" value="0.10"></div><div><label for="feedback">Ω feedback gain (0–1)</label><input id="feedback" type="number" min="0" max="1" step="0.01" value="0.30"></div></div>
<label for="signalText">Phonetic / token sequence (speculative annotation only)</label><textarea id="signalText" placeholder="POP DELTA FUEGA PIN FUEGAMUNO DERKA DULOP BAM CHOP LUEGS BIN NOCHE">POP DELTA FUEGA PIN FUEGAMUNO DERKA DULOP BAM CHOP LUEGS BIN NOCHE</textarea>
<label for="scripture">Optional scripture reference or text</label><input id="scripture" placeholder="e.g. John 8:32 (reference only; not an authority engine)">
<button id="neuroBtn" onclick="runNeuro()">Run unified simulation</button><div id="neuroOutput" class="status output">Ready · configure the five layers and run.</div>
<div class="grid"><div class="item"><b>Δ5 aggregate</b><div id="deltaMetric" class="status">—</div></div><div class="item"><b>Peak load A(t)</b><div id="loadMetric" class="status">—</div></div><div class="item"><b>POP events</b><div id="popMetric" class="status">—</div></div><div class="item"><b>Ω stabilized output</b><div id="omegaMetric" class="status">—</div></div></div>
<hr><h3>Multi-engine simulation review</h3>
<p class="muted">Send the same deterministic simulation summary to every connected AI provider concurrently. Compare interpretations, assumptions, limitations, and suggested software experiments. Provider outputs are opinions, not measurements or validated findings.</p>
<button id="consensusBtn" class="secondary" onclick="reviewNeuro()">Compare with all connected AI engines</button>
<div id="consensusSummary" class="status">Run the simulation first, then compare connected engines.</div>
<div id="consensusResults" class="grid"></div>
</section>
<footer>iWonder local host · API keys are not sent to the browser after saving · Provider usage may incur charges · Keep this server private.</footer>
</main>
<script>
async function api(path,body){const r=await fetch(path,{method:body?'POST':'GET',headers:body?{'Content-Type':'application/json'}:{},body:body?JSON.stringify(body):undefined});const d=await r.json();if(!r.ok)throw Error(d.error||'Request failed');return d}
const providerIds=['openai','anthropic','gemini','groq','mistral','deepseek','xai','openrouter','together','fireworks','perplexity'];
async function saveKeys(){const keys={},models={};for(const p of providerIds){keys[p]=document.getElementById('key_'+p).value;models[p]=document.getElementById('model_'+p).value;}const msg=document.getElementById('configMsg');try{const d=await api('/api/config',{keys,models});for(const p of providerIds)document.getElementById('key_'+p).value='';msg.textContent=d.message;status()}catch(e){msg.textContent=e.message}}
async function status(){try{const d=await api('/api/status');for(const p of providerIds){const label=d.providers[p]?'● Connected (key held in RAM)':'○ Not connected';for(const prefix of ['status_','overview_']){const el=document.getElementById(prefix+p);if(el)el.textContent=label;}}}catch(e){}}
async function testProvider(p){const msg=document.getElementById('configMsg');msg.textContent='Testing '+p+'...';try{const d=await api('/api/test',{provider:p});msg.textContent=d.message;status()}catch(e){msg.textContent='Connection test failed: '+e.message}}
async function clearProvider(p){const msg=document.getElementById('configMsg');try{const d=await api('/api/clear',{provider:p});document.getElementById('key_'+p).value='';msg.textContent=d.message;status()}catch(e){msg.textContent=e.message}}
async function ask(){const q=document.getElementById('question').value.trim();if(!q)return;const btn=document.getElementById('askBtn'),out=document.getElementById('answer');btn.disabled=true;out.textContent='iWonder consulting connected engines...';try{const d=await api('/api/chat',{prompt:q,domain:document.getElementById('domain').value,provider:document.getElementById('engine').value,mode:document.getElementById('mode').value});out.textContent=d.results.map(x=>'['+(x.stage?x.stage+' · ':'')+(x.provider||'Engine')+(x.model?' · '+x.model:'')+']\n'+(x.text||x.error||'No response')+(x.citations&&x.citations.length?'\n\nSources: '+x.citations.join(' | '):'')).join('\n\n'+'─'.repeat(32)+'\n\n');renderPipeline(d.pipeline);loadHistory()}catch(e){out.textContent='Error: '+e.message}finally{btn.disabled=false}}
function renderPipeline(p){if(!p)return;document.getElementById('pipelineStatus').textContent='Run: '+p.run_id+'\nAlgorithm: '+p.algorithm+' · Leaves: '+p.leaf_count+' · Engines with results/errors: '+p.leaf_count+'\nCreated: '+p.created_at;document.getElementById('merkleRoot').value=p.root;document.getElementById('merkleLeaves').innerHTML=(p.leaves||[]).map(x=>'<div class="item"><b>'+esc(x.provider)+'</b> · '+esc(x.model)+'<div class="muted">'+esc(x.sha256)+'</div></div>').join('')||'No pipeline leaves yet.';}
async function loadPipeline(){try{const d=await api('/api/pipeline');if(d.pipeline)renderPipeline(d.pipeline);}catch(e){document.getElementById('pipelineStatus').textContent=e.message;}}
async function verifyPipeline(){const o=document.getElementById('pipelineStatus');try{const d=await api('/api/pipeline/verify',{});o.textContent='Merkle root verification: '+(d.valid?'VALID':'INVALID')+'\nComputed root: '+d.computed_root+'\nStored root: '+d.stored_root;}catch(e){o.textContent=e.message;}}
async function loadHistory(){try{const d=await api('/api/history');document.getElementById('history').innerHTML=d.history.length?d.history.slice().reverse().map(x=>'<div class="item"><div class="tag">'+esc(x.provider)+' · '+esc(x.time)+'</div>'+esc(x.prompt)+'</div>').join(''):'No requests yet.'}catch(e){}}
async function saveNote(){const t=document.getElementById('note').value.trim();if(!t)return;try{await api('/api/notes',{text:t});document.getElementById('note').value='';loadNotes()}catch(e){document.getElementById('notes').textContent=e.message}}
async function loadNotes(){try{const d=await api('/api/notes');document.getElementById('notes').innerHTML=d.notes.map(x=>'<div class="item">'+esc(x.text)+'</div>').join('')||'No notes yet.'}catch(e){}}
async function ingest(){const urls=document.getElementById('ingestUrls').value.split(/\n+/).map(x=>x.trim()).filter(Boolean);if(!urls.length)return;const b=document.getElementById('ingestBtn'),o=document.getElementById('ingestStatus');b.disabled=true;o.textContent='Collecting and indexing public sources...';try{const d=await api('/api/ingest',{urls});o.textContent=d.message+'\n'+d.results.map(x=>(x.ok?'✓ ':'✕ ')+x.url+' — '+(x.title||x.error||'')).join('\n');loadIngest()}catch(e){o.textContent=e.message}finally{b.disabled=false}}
async function loadIngest(){try{const d=await api('/api/ingest');document.getElementById('ingestMetrics').textContent='Documents: '+d.stats.documents+' · Fetches: '+d.stats.requests+' · Bytes consumed: '+d.stats.bytes+' · Errors: '+d.stats.errors;document.getElementById('ingestDocs').innerHTML=d.documents.slice().reverse().slice(0,10).map(x=>'<div class="item"><b>'+esc(x.title||x.url)+'</b><div class="muted">'+esc(x.url)+' · '+x.bytes+' bytes</div><div>'+esc(x.preview||'')+'</div></div>').join('')||'No documents ingested yet.'}catch(e){}}

async function runNeuro(){const b=document.getElementById('neuroBtn'),o=document.getElementById('neuroOutput');b.disabled=true;o.textContent='Running deterministic Δ5 / threshold / POP / Ω and token annotation...';try{const layers=[1,2,3,4,5].map(i=>Number(document.getElementById('layer'+i).value));const d=await api('/api/neuro-sim',{layers,threshold:Number(document.getElementById('threshold').value),decay:Number(document.getElementById('decay').value),feedback:Number(document.getElementById('feedback').value),sequence:document.getElementById('signalText').value,scripture:document.getElementById('scripture').value});window.lastNeuroResult=d;document.getElementById('deltaMetric').textContent=d.delta5.toFixed(2);document.getElementById('loadMetric').textContent=d.peak_load.toFixed(2);document.getElementById('popMetric').textContent=d.pop_events.length;document.getElementById('omegaMetric').textContent=d.omega_output.toFixed(2);o.textContent='SIMULATION ONLY · '+d.state+'\nΔ5 aggregate: '+d.delta5.toFixed(2)+'\nThreshold θ: '+d.threshold.toFixed(2)+'\nPeak load A(t): '+d.peak_load.toFixed(2)+'\nPOP events: '+(d.pop_events.length?d.pop_events.join(', '):'none')+'\nΩ stabilized output: '+d.omega_output.toFixed(2)+'\nTimestamp / state lock: '+d.timestamp+'\n\nTOKEN ANNOTATION\n'+d.tokens.map(t=>t.token+' · '+t.classification+' · syllables='+t.syllables+' · rhythm weight='+t.weight.toFixed(2)).join('\n')+'\n\n'+(d.scripture_reference?'Scripture reference supplied: '+d.scripture_reference+' (reference only; not interpreted as a measurement).\n':'')+'No neurophysiological or emotional inference is performed.';}catch(e){o.textContent='Error: '+e.message}finally{b.disabled=false}}
async function reviewNeuro(){const b=document.getElementById('consensusBtn'),summary=document.getElementById('consensusSummary'),cards=document.getElementById('consensusResults');const sim=window.lastNeuroResult;if(!sim){summary.textContent='Run the unified simulation first.';return;}b.disabled=true;summary.textContent='Sending the same simulation packet to all connected engines in parallel...';cards.innerHTML='';try{const d=await api('/api/neuro-consensus',{simulation:sim});summary.textContent='Completed '+d.completed+' of '+d.requested+' connected engine reviews. Each engine received the same input packet.';cards.innerHTML=d.results.map(x=>'<div class="item"><b>'+esc(x.provider||'Engine')+'</b><div class="muted">'+esc(x.model||'')+(x.error?' · Error':' · Review received')+'</div><div style="white-space:pre-wrap">'+esc(x.text||x.error||'No response')+'</div></div>').join('')||'No connected engines returned a review.';}catch(e){summary.textContent='Review failed: '+e.message;}finally{b.disabled=false;}}

function moneyUSD(n){return Number(n).toLocaleString('en-US',{style:'currency',currency:'USD',maximumFractionDigits:2})}
function drawBitcoinChart(prices){const svg=document.getElementById('btcChart');if(!prices||prices.length<2){svg.innerHTML='<text x="20" y="35" fill="#9baac5">7-day trend unavailable</text>';return;}const vals=prices.map(x=>Number(x[1]));const lo=Math.min(...vals),hi=Math.max(...vals),span=hi-lo||1;const pts=vals.map((v,i)=>`${(20+i*860/(vals.length-1)).toFixed(1)},${(155-(v-lo)/span*130).toFixed(1)}`).join(' ');svg.innerHTML=`<polyline points="${pts}" fill="none" stroke="#8ab4ff" stroke-width="3" stroke-linecap="round" stroke-linejoin="round"/><text x="20" y="18" fill="#9baac5" font-size="12">${moneyUSD(hi)}</text><text x="20" y="173" fill="#9baac5" font-size="12">${moneyUSD(lo)}</text>`;}
async function loadBitcoin(seal=false){const b=document.getElementById('btcBtn'),o=document.getElementById('btcStatus');if(seal)b.disabled=true;o.textContent='Fetching current Bitcoin market data...';try{const d=await api('/api/bitcoin'+(seal?'?seal=1':''));document.getElementById('btcPrice').textContent=moneyUSD(d.price_usd);document.getElementById('btcChange').textContent=(d.change_24h>=0?'+':'')+d.change_24h.toFixed(2)+'%';document.getElementById('btcMarketCap').textContent=moneyUSD(d.market_cap_usd);document.getElementById('btcVolume').textContent=moneyUSD(d.volume_24h_usd);document.getElementById('btcSupply').textContent=Number(d.circulating_supply).toLocaleString('en-US',{maximumFractionDigits:0})+' BTC';document.getElementById('btcAth').textContent=moneyUSD(d.ath_usd);document.getElementById('btcUpdated').textContent='Updated '+new Date(d.updated_at).toLocaleString();drawBitcoinChart(d.seven_day_prices||[]);o.textContent=(d.sealed?'Bitcoin snapshot added to Merkle tree. Leaf SHA-256: '+d.leaf_sha256+'\nMerkle root: '+d.merkle_root:'Live snapshot loaded. Press refresh to seal it into the Merkle tree.')+'\nSource: CoinGecko public market API. Data may be delayed.';if(d.sealed)await loadPipeline();}catch(e){o.textContent='Bitcoin data unavailable: '+e.message;}finally{b.disabled=false;}}

async function bondRun(){
 const b=document.getElementById('bondBtn'),o=document.getElementById('bondOutput');
 b.disabled=true;o.textContent='Calculating and sealing bond scenario into SHA-256 Merkle tree...';
 try{
  const d=await api('/api/bond-sim',{
   bond_type:document.getElementById('bondType').value,
   principal:Number(document.getElementById('bondPrincipal').value),
   annual_yield_percent:Number(document.getElementById('bondYield').value),
   years:Number(document.getElementById('bondYears').value),
   monthly_contribution:Number(document.getElementById('bondMonthly').value),
   compounding_per_year:Number(document.getElementById('bondFrequency').value)
  });
  const money=n=>n.toLocaleString('en-US',{style:'currency',currency:'USD'});
  o.textContent='ILLUSTRATIVE SIMULATION ONLY · '+d.bond_type+
   '\\nStarting investment: '+money(d.principal)+
   '\\nMonthly contributions: '+money(d.monthly_contribution)+
   '\\nAnnual yield assumption: '+d.annual_yield_percent+'% · '+d.years+' years'+
   '\\nEstimated ending value: '+money(d.ending_value)+
   '\\nTotal contributions: '+money(d.total_contributions)+
   '\\nEstimated growth: '+money(d.estimated_growth)+
   '\\n\\nMerkle leaf SHA-256: '+d.leaf_sha256+
   '\\nUpdated Merkle root: '+d.merkle_root+
   '\\n\\nYear-by-year estimate:\\n'+d.yearly.map(x=>'Year '+x.year+': '+money(x.value)).join('\\n')+
   '\\n\\nConstant-yield model; actual prices, yields, taxes, fees, credit/default risk, and fund distributions can differ.';
  await loadPipeline();
 }catch(e){o.textContent='Error: '+e.message}finally{b.disabled=false}
}

async function deerRun(){const b=document.getElementById('deerBtn'),o=document.getElementById('deerOutput');b.disabled=true;o.textContent='🦌 Deer catalyst activated · calculating scenarios...';try{const d=await api('/api/deer-sim',{starting_capital:Number(document.getElementById('seedCash').value),monthly_rate_percent:Number(document.getElementById('growthRate').value),cycles:Number(document.getElementById('cycles').value)});o.textContent='SIMULATION ONLY · '+d.cycles+' monthly cycles\nStarting capital: $'+d.starting_capital.toLocaleString('en-US',{minimumFractionDigits:2,maximumFractionDigits:2})+'\nAssumed monthly rate: '+d.monthly_rate_percent+'%\nIllustrative ending balance: $'+d.ending_balance.toLocaleString('en-US',{minimumFractionDigits:2,maximumFractionDigits:2})+'\nIllustrative change: $'+d.change.toLocaleString('en-US',{minimumFractionDigits:2,maximumFractionDigits:2})+'\n\nNo real funds were created, located, invested, or moved.'}catch(e){o.textContent='Error: '+e.message}finally{b.disabled=false}}


async function runTerminal(){const input=document.getElementById('terminalCommand'),screen=document.getElementById('terminalScreen'),btn=document.getElementById('terminalRunBtn'),cmd=input.value.trim();if(!cmd)return;btn.disabled=true;try{const d=await api('/api/terminal',{command:cmd});screen.textContent += '\n$ '+cmd+'\n'+(d.output||'(no output)')+'\n';screen.scrollTop=screen.scrollHeight;document.getElementById('terminalStatus').textContent='Working directory: '+d.cwd+' · exit '+d.exit_code;input.value='';}catch(e){screen.textContent+='\n$ '+cmd+'\nERROR: '+e.message+'\n';screen.scrollTop=screen.scrollHeight;}finally{btn.disabled=false;input.focus();}}

function esc(s){return String(s).replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]))}
status();loadHistory();loadNotes();loadIngest();loadPipeline();loadBitcoin(false);
</script></body></html>"""


def merkle_manifest(results: list[dict]) -> dict:
    """Build a deterministic SHA-256 Merkle tree over normalized engine results."""
    ordered = sorted(results, key=lambda item: (str(item.get("provider", "")), str(item.get("model", ""))))
    leaves = []
    level = []
    for item in ordered:
        record = {
            "provider": str(item.get("provider", "")),
            "model": str(item.get("model", "")),
            "text": str(item.get("text", "")),
            "error": str(item.get("error", "")),
            "citations": item.get("citations", []) if isinstance(item.get("citations", []), list) else [],
        }
        encoded = json.dumps(record, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
        digest = hashlib.sha256(b"\x00" + encoded).digest()
        level.append(digest)
        leaves.append({"provider": record["provider"], "model": record["model"], "sha256": digest.hex()})
    if not level:
        root = hashlib.sha256(b"\x00EMPTY-iWONDER-MERKLE").hexdigest()
    else:
        while len(level) > 1:
            if len(level) % 2:
                level.append(level[-1])
            level = [hashlib.sha256(b"\x01" + level[i] + level[i + 1]).digest() for i in range(0, len(level), 2)]
        root = level[0].hex()
    return {"algorithm": "SHA-256", "tree": "binary Merkle tree; odd nodes duplicated", "leaf_count": len(leaves), "leaves": leaves, "root": root}


def http_json(url: str, key: str, payload: dict) -> dict:
    req = Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urlopen(req, timeout=120) as response:
            return json.loads(response.read().decode("utf-8"))
    except HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")
        try:
            parsed = json.loads(detail)
            err = parsed.get("error", parsed)
            if isinstance(err, dict):
                detail = err.get("message", json.dumps(err))
            else:
                detail = str(err)
        except Exception:
            pass
        raise RuntimeError(f"Provider returned HTTP {exc.code}: {detail[:1200]}") from exc
    except URLError as exc:
        raise RuntimeError(f"Network error contacting provider: {exc.reason}") from exc


def call_provider(provider: str, prompt: str, domain: str, mode: str = "integrated") -> dict:
    if provider not in PROVIDERS:
        raise RuntimeError(f"Unsupported provider: {provider}")
    spec = PROVIDERS[provider]
    with LOCK:
        key, model = KEYS.get(provider, ""), MODELS.get(provider, spec["default_model"])
    if not key:
        raise RuntimeError(f"{spec['name']} API key is not configured.")
    mode_instructions = {
        "integrated": "Integrate reasoning, knowledge, creativity, and practical execution planning.",
        "research": "Act as a research engine. Separate facts, interpretations, open questions, and evidence needed. Never invent sources.",
        "mathematical": "Define variables, show derivations, check assumptions, and verify results where possible.",
        "simulation": "Identify components, inputs, feedback loops, constraints, scenarios, and measurable outputs. Label hypothetical results clearly.",
        "communication": "Interpret intent, clarify meaning, and produce precise language suited to the requested audience.",
        "decision": "Compare options against explicit criteria, surface trade-offs and uncertainties, and recommend a reasoned next step.",
    }
    with LOCK:
        memory_snapshot = [n.get("text", "") for n in NOTES[-20:]]
    memory_context = "\n".join(f"- {item[:1500]}" for item in memory_snapshot)
    with INGEST_LOCK:
        corpus_snapshot = list(INGESTED[-12:])
    corpus_context = "\n\n".join(f"SOURCE: {d['title']}\nURL: {d['url']}\nEXTRACT: {d['text'][:5000]}" for d in corpus_snapshot)
    system = (f"You are {spec['name']}, an intelligence engine inside iWonder. Operating mode: {mode}. "
              f"{mode_instructions.get(mode, mode_instructions['integrated'])} User-selected domain: {domain}. "
              "Use relevant saved iWonder notes as user-provided context, not verified facts. Distinguish facts from assumptions; never invent citations. "
              "If live web access or external actions are unavailable, say so.\n\nRelevant iWonder memory notes:\n" +
              (memory_context or "(No saved notes yet.)") + "\n\nRetrieved public-source corpus:\n" +
              (corpus_context or "(No public documents ingested.)"))
    if spec["protocol"] == "gemini":
        payload = {"systemInstruction": {"parts": [{"text": system}]},
                   "contents": [{"role": "user", "parts": [{"text": prompt}]}],
                   "generationConfig": {"temperature": 0.4, "maxOutputTokens": 4096}}
        if mode == "research": payload["tools"] = [{"google_search": {}}]
        url = spec["url"].format(model=model) + "?" + urlencode({"key": key})
        req = Request(url, data=json.dumps(payload).encode(), headers={"content-type": "application/json"}, method="POST")
    elif spec["protocol"] == "anthropic":
        payload = {"model": model, "max_tokens": 4096, "temperature": 0.4, "system": system,
                   "messages": [{"role": "user", "content": prompt}]}
        req = Request(spec["url"], data=json.dumps(payload).encode(),
                      headers={"x-api-key": key, "anthropic-version": "2023-06-01", "content-type": "application/json"}, method="POST")
    else:
        payload = {"model": model, "temperature": 0.4, "max_tokens": 4096,
                   "messages": [{"role": "system", "content": system}, {"role": "user", "content": prompt}]}
        req = Request(spec["url"], data=json.dumps(payload).encode(),
                      headers={"Authorization": f"Bearer {key}", "content-type": "application/json"}, method="POST")
    try:
        with urlopen(req, timeout=120) as response:
            data = json.loads(response.read().decode("utf-8"))
    except HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")
        try:
            parsed = json.loads(detail); err = parsed.get("error", parsed)
            detail = err.get("message", str(err)) if isinstance(err, dict) else str(err)
        except Exception: pass
        raise RuntimeError(f"{spec['name']} API returned HTTP {exc.code}: {detail[:1200]}") from exc
    except URLError as exc:
        raise RuntimeError(f"Network error contacting {spec['name']}: {exc.reason}") from exc
    citations, usage = [], data.get("usage") or data.get("usageMetadata")
    if spec["protocol"] == "gemini":
        candidates = data.get("candidates", []); parts = candidates[0].get("content", {}).get("parts", []) if candidates else []
        answer = "\n".join(str(x.get("text", "")) for x in parts if isinstance(x, dict) and x.get("text"))
        grounding = candidates[0].get("groundingMetadata", {}) if candidates else {}
        for chunk in grounding.get("groundingChunks", []):
            web = chunk.get("web", {})
            if web.get("uri"): citations.append(f"{web.get('title', 'Source')}: {web['uri']}")
    elif spec["protocol"] == "anthropic":
        answer = "\n".join(x.get("text", "") for x in data.get("content", []) if x.get("type") == "text")
    else:
        choices = data.get("choices", []); answer = choices[0].get("message", {}).get("content", "") if choices else ""
        if isinstance(answer, list): answer = "\n".join(str(x.get("text", "")) for x in answer if isinstance(x, dict))
    return {"provider": spec["name"], "model": model, "text": answer or f"{spec['name']} returned no text content.", "citations": citations, "usage": usage}


def _public_http_url(raw: str) -> str:
    u = urlparse(raw.strip())
    if u.scheme not in {"http", "https"} or not u.hostname or u.username or u.password:
        raise ValueError("Only public http/https URLs are accepted")
    host = u.hostname.lower().rstrip(".")
    if host in {"localhost", "localhost.localdomain"} or host.endswith(".local"):
        raise ValueError("Local and private-network hosts are blocked")
    try:
        addresses = socket.getaddrinfo(host, u.port or (443 if u.scheme == "https" else 80), type=socket.SOCK_STREAM)
        for item in addresses:
            ip = ipaddress.ip_address(item[4][0])
            if not ip.is_global:
                raise ValueError("Private, loopback, and reserved IP destinations are blocked")
    except socket.gaierror as exc:
        raise ValueError("Host could not be resolved") from exc
    return raw.strip()


def fetch_public_document(raw: str) -> dict:
    url = _public_http_url(raw)
    host = urlparse(url).hostname or ""
    with INGEST_LOCK:
        wait = 1.0 - (time.monotonic() - HOST_LAST_FETCH.get(host, 0.0))
        if wait > 0:
            time.sleep(wait)
        HOST_LAST_FETCH[host] = time.monotonic()
    req = Request(url, headers={"User-Agent": "iWonderResearchBot/1.0 (polite public-source reader)", "Accept": "text/html,application/rss+xml,application/atom+xml,application/xml,text/plain;q=0.9,*/*;q=0.5"})
    with urlopen(req, timeout=FETCH_TIMEOUT) as response:
        final_url = response.geturl()
        # Revalidate redirect destination to reduce SSRF exposure.
        _public_http_url(final_url)
        content_type = response.headers.get_content_type()
        raw_bytes = response.read(MAX_FETCH_BYTES + 1)
    if len(raw_bytes) > MAX_FETCH_BYTES:
        raise ValueError("Document exceeds 1 MB limit")
    charset = "utf-8"
    try:
        charset = response.headers.get_content_charset() or "utf-8"
    except Exception:
        pass
    body = raw_bytes.decode(charset, errors="replace")
    title = ""
    if "html" in content_type or "xml" in content_type or body.lstrip().startswith("<"):
        title_match = re.search(r"<title[^>]*>(.*?)</title>", body, re.I | re.S)
        if title_match:
            title = html_lib.unescape(re.sub(r"<[^>]+>", " ", title_match.group(1))).strip()
        body = re.sub(r"(?is)<(script|style|noscript|svg)[^>]*>.*?</\1>", " ", body)
        body = re.sub(r"(?s)<[^>]+>", " ", body)
        body = html_lib.unescape(body)
    text = re.sub(r"\s+", " ", body).strip()
    if not title:
        title = text[:120] or final_url
    return {"url": final_url, "title": title[:240], "text": text[:250000], "bytes": len(raw_bytes), "content_type": content_type, "fetched_at": datetime.now(timezone.utc).isoformat()}


class Handler(BaseHTTPRequestHandler):
    server_version = "iWonderLocal/7.0"

    def log_message(self, fmt, *args):
        logging.info("%s - %s", self.address_string(), fmt % args)

    def send_json(self, status: int, obj: dict):
        raw = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(raw)

    def read_body(self) -> dict:
        try:
            size = int(self.headers.get("Content-Length", "0"))
        except ValueError as exc:
            raise ValueError("Invalid Content-Length") from exc
        if size < 0 or size > MAX_BODY:
            raise ValueError("Request body too large")
        try:
            data = json.loads(self.rfile.read(size).decode("utf-8") or "{}")
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError("Body must be valid JSON") from exc
        if not isinstance(data, dict):
            raise ValueError("JSON body must be an object")
        return data

    def do_GET(self):
        route = urlparse(self.path).path
        if route == "/":
            raw = HTML.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(raw)
        elif route == "/api/health":
            self.send_json(200, {"status": "ok", "app": APP, "version": VERSION,
                                 "providers": list(PROVIDERS)})
        elif route == "/api/bitcoin":
            try:
                req = Request("https://api.coingecko.com/api/v3/coins/bitcoin?localization=false&tickers=false&market_data=true&community_data=false&developer_data=false", headers={"User-Agent": "iWONDER-Bitcoin-Analytics/1.0", "Accept": "application/json"})
                with urlopen(req, timeout=12) as response:
                    market = json.loads(response.read().decode("utf-8"))
                md = market.get("market_data") or {}
                current = md.get("current_price") or {}
                changes = md.get("price_change_percentage_24h")
                prices = []
                try:
                    chart_req = Request("https://api.coingecko.com/api/v3/coins/bitcoin/market_chart?vs_currency=usd&days=7&interval=hourly", headers={"User-Agent": "iWONDER-Bitcoin-Analytics/1.0", "Accept": "application/json"})
                    with urlopen(chart_req, timeout=12) as response:
                        prices = json.loads(response.read().decode("utf-8")).get("prices", [])
                except Exception:
                    prices = []
                snapshot = {
                    "schema": "iwonder.bitcoin-analytics.v1",
                    "asset": "Bitcoin", "symbol": "BTC", "currency": "USD",
                    "price_usd": float(current.get("usd", 0)),
                    "change_24h": float(changes or 0),
                    "market_cap_usd": float((md.get("market_cap") or {}).get("usd", 0)),
                    "volume_24h_usd": float((md.get("total_volume") or {}).get("usd", 0)),
                    "circulating_supply": float(md.get("circulating_supply") or 0),
                    "ath_usd": float((md.get("ath") or {}).get("usd", 0)),
                    "seven_day_prices": prices,
                    "updated_at": datetime.now(timezone.utc).isoformat(),
                    "source": "CoinGecko public API"
                }
                if urlparse(self.path).query and "seal=1" in urlparse(self.path).query:
                    record = {"provider": "Bitcoin Analytics", "model": "coingecko-market-snapshot-v1", "text": json.dumps(snapshot, ensure_ascii=False, sort_keys=True, separators=(",", ":")), "error": "", "citations": ["https://www.coingecko.com/en/coins/bitcoin"]}
                    with LOCK:
                        existing = list(PIPELINE_LAST.get("normalized_results", [])) if PIPELINE_LAST else []
                        existing = [x for x in existing if x.get("provider") != "Bitcoin Analytics"]
                        existing.append(record)
                        manifest = merkle_manifest(existing)
                        pipeline = {**manifest, "run_id": PIPELINE_LAST.get("run_id", str(uuid.uuid4())) if PIPELINE_LAST else str(uuid.uuid4()), "root_commitment": manifest["root"], "normalized_results": sorted(existing, key=lambda x: (str(x.get("provider", "")), str(x.get("model", "")))), "created_at": datetime.now(timezone.utc).isoformat(), "requested_engines": list(PIPELINE_LAST.get("requested_engines", [])) if PIPELINE_LAST else [], "successful": sum(1 for x in existing if x.get("text") and not x.get("error")), "failed": sum(1 for x in existing if x.get("error")), "includes_bitcoin_analytics": True}
                        PIPELINE_LAST.clear(); PIPELINE_LAST.update(pipeline)
                        leaf = next(x for x in manifest["leaves"] if x["provider"] == "Bitcoin Analytics")
                    snapshot["sealed"] = True; snapshot["leaf_sha256"] = leaf["sha256"]; snapshot["merkle_root"] = manifest["root"]
                else:
                    snapshot["sealed"] = False
                self.send_json(200, snapshot)
            except Exception as exc:
                self.send_json(502, {"error": "Bitcoin market data request failed: " + (str(exc)[:240] or "unknown upstream error")})
        elif route == "/api/terminal":
            with TERMINAL_LOCK:
                self.send_json(200, {"cwd": TERMINAL_CWD})
        elif route == "/api/status":
            with LOCK:
                status = {name: bool(KEYS.get(name)) for name in PROVIDERS}
            self.send_json(200, {"providers": status})
        elif route == "/api/ingest":
            with INGEST_LOCK:
                docs = [{k: d.get(k) for k in ("url", "title", "bytes", "content_type", "fetched_at", "preview")} for d in INGESTED]
                stats = dict(INGEST_STATS)
            self.send_json(200, {"stats": stats, "documents": docs})
        elif route == "/api/history":
            with LOCK:
                history = list(HISTORY)
            self.send_json(200, {"history": history})
        elif route == "/api/pipeline":
            with LOCK:
                pipeline = {k: v for k, v in PIPELINE_LAST.items() if k != "normalized_results"} if PIPELINE_LAST else None
            self.send_json(200, {"pipeline": pipeline})
        elif route == "/api/notes":
            with LOCK:
                notes = list(NOTES)
            self.send_json(200, {"notes": notes})
        else:
            self.send_json(404, {"error": "Not found"})

    def do_POST(self):
        route = urlparse(self.path).path
        try:
            data = self.read_body()
        except ValueError as exc:
            self.send_json(400, {"error": str(exc)})
            return

        if route == "/api/terminal":
            global TERMINAL_CWD
            command = data.get("command", "")
            if not isinstance(command, str) or not command.strip() or len(command) > 500:
                self.send_json(400, {"error": "Enter one command (maximum 500 characters)."}); return
            import shlex, subprocess
            try:
                parts = shlex.split(command)
            except ValueError as exc:
                self.send_json(400, {"error": "Command parse error: " + str(exc)}); return
            if not parts:
                self.send_json(400, {"error": "Empty command."}); return
            name, args = parts[0], parts[1:]
            with TERMINAL_LOCK:
                if name == "help" and not args:
                    output = "Supported: help, pwd, ls [-la] [path], cd [path], whoami, date, uname [-a], python --version, python3 --version, pip --version, git --version, clear\nBlocked: arbitrary shell commands, scripts, sudo, writes, and destructive operations."
                    self.send_json(200, {"output": output, "cwd": os.path.relpath(TERMINAL_CWD, APP_DIR), "exit_code": 0}); return
                if name == "clear" and not args:
                    self.send_json(200, {"output": "[terminal clear requested]", "cwd": os.path.relpath(TERMINAL_CWD, APP_DIR), "exit_code": 0}); return
                if name == "cd":
                    target = args[0] if args else APP_DIR
                    if len(args) > 1:
                        self.send_json(400, {"error": "cd accepts one path."}); return
                    resolved = os.path.realpath(os.path.join(TERMINAL_CWD, target))
                    if os.path.commonpath([APP_DIR, resolved]) != APP_DIR or not os.path.isdir(resolved):
                        self.send_json(400, {"error": "Directory not found or outside the iWONDER app folder."}); return
                    TERMINAL_CWD = resolved
                    self.send_json(200, {"output": "", "cwd": os.path.relpath(TERMINAL_CWD, APP_DIR), "exit_code": 0}); return
                allowed = {"pwd": [], "ls": ["-a", "-l", "-la", "-al"], "whoami": [], "date": [], "uname": ["-a"], "python": ["--version"], "python3": ["--version"], "pip": ["--version"], "git": ["--version"]}
                if name not in allowed or (name in {"pwd", "whoami", "date"} and args) or (name == "uname" and args not in ([], ["-a"])) or (name in {"python", "python3", "pip", "git"} and args != ["--version"]):
                    self.send_json(403, {"error": "Command not allowed. Type help for the supported command list."}); return
                if name == "ls":
                    flags = [x for x in args if x.startswith("-")]
                    paths = [x for x in args if not x.startswith("-")]
                    if any(x not in allowed["ls"] for x in flags) or len(paths) > 1:
                        self.send_json(400, {"error": "Use ls [-la] [path]."}); return
                    target = os.path.realpath(os.path.join(TERMINAL_CWD, paths[0] if paths else "."))
                    if os.path.commonpath([APP_DIR, target]) != APP_DIR:
                        self.send_json(403, {"error": "Path is outside the iWONDER app folder."}); return
                    args = (flags[:1] if flags else []) + [target]
                argv = [name] + args
                try:
                    result = subprocess.run(argv, cwd=TERMINAL_CWD, capture_output=True, text=True, timeout=5, check=False, shell=False)
                    output = (result.stdout + result.stderr).strip()[:12000]
                    self.send_json(200, {"output": output, "cwd": os.path.relpath(TERMINAL_CWD, APP_DIR), "exit_code": result.returncode})
                except (OSError, subprocess.TimeoutExpired) as exc:
                    self.send_json(400, {"error": "Command failed or timed out: " + str(exc)[:200]})
            return
        if route == "/api/config":
            keys = data.get("keys", {})
            models = data.get("models", {})
            if not isinstance(keys, dict) or not isinstance(models, dict):
                self.send_json(400, {"error": "keys and models must be objects"})
                return
            with LOCK:
                for name in PROVIDERS:
                    value = keys.get(name)
                    if isinstance(value, str) and value.strip():
                        KEYS[name] = value.strip()
                    model = models.get(name)
                    if isinstance(model, str) and model.strip():
                        MODELS[name] = model.strip()[:200]
                status = {name: bool(KEYS.get(name)) for name in PROVIDERS}
            self.send_json(200, {"providers": status,
                                 "message": "Connections saved in server memory only."})
        elif route == "/api/clear":
            provider = str(data.get("provider", "gemini"))
            if provider not in PROVIDERS:
                self.send_json(400, {"error": "Unknown provider."}); return
            with LOCK: KEYS[provider] = ""
            self.send_json(200, {"cleared": True, "message": PROVIDERS[provider]["name"] + " key cleared from server memory."})
        elif route == "/api/test":
            provider = str(data.get("provider", "gemini"))
            if provider not in PROVIDERS:
                self.send_json(400, {"error": "Unknown provider."}); return
            try:
                result = call_provider(provider, "Reply with exactly: connection successful.", "Connection test", "integrated")
                self.send_json(200, {"ok": True, "message": PROVIDERS[provider]["name"] + " connection successful. Model: " + result.get("model", MODELS[provider])})
            except Exception as exc: self.send_json(502, {"error": str(exc)})
        elif route == "/api/ingest":
            urls = data.get("urls", [])
            if not isinstance(urls, list) or not urls or len(urls) > MAX_URLS_PER_BATCH or not all(isinstance(x, str) for x in urls):
                self.send_json(400, {"error": "Provide 1–8 public URLs as a list."})
                return
            results = []
            for raw in urls:
                try:
                    doc = fetch_public_document(raw)
                    digest = __import__("hashlib").sha256((doc["url"] + doc["text"][:5000]).encode()).hexdigest()
                    doc["id"] = digest
                    doc["preview"] = doc["text"][:500]
                    with INGEST_LOCK:
                        if not any(x["id"] == digest for x in INGESTED):
                            INGESTED.append(doc)
                            del INGESTED[:-200]
                            INGEST_STATS["documents"] += 1
                            INGEST_STATS["bytes"] += doc["bytes"]
                        INGEST_STATS["requests"] += 1
                    results.append({"ok": True, "url": doc["url"], "title": doc["title"], "bytes": doc["bytes"]})
                except Exception as exc:
                    with INGEST_LOCK:
                        INGEST_STATS["requests"] += 1
                        INGEST_STATS["errors"] += 1
                    results.append({"ok": False, "url": raw[:500], "error": str(exc)[:400]})
            self.send_json(200, {"results": results, "message": "Batch complete. Duplicate documents were skipped; each source was fetched with limits."})
        elif route == "/api/chat":
            prompt = str(data.get("prompt", "")).strip()
            provider = str(data.get("provider", "all"))
            domain = str(data.get("domain", "General intelligence"))[:120]
            mode = str(data.get("mode", "integrated"))[:40]
            if mode not in {"integrated", "research", "mathematical", "simulation", "communication", "decision"}:
                mode = "integrated"
            if not prompt:
                self.send_json(400, {"error": "Prompt cannot be empty"})
                return
            if len(prompt) > 20000:
                self.send_json(400, {"error": "Prompt is too long (20,000 character limit)"})
                return
            if provider != "all" and provider not in PROVIDERS:
                self.send_json(400, {"error": "Unknown provider selection."}); return
            with LOCK:
                connected = [name for name in PROVIDERS if KEYS.get(name)]
            selected = connected if provider == "all" else ([provider] if provider in connected else [])
            if not selected:
                self.send_json(400, {"error": "No selected engine is connected. Add an API key and save the connection."}); return
            from concurrent.futures import ThreadPoolExecutor, as_completed
            results = []
            with ThreadPoolExecutor(max_workers=min(12, len(selected))) as pool:
                futures = {pool.submit(call_provider, name, prompt, domain, mode): name for name in selected}
                for future in as_completed(futures):
                    name = futures[future]
                    try: results.append(future.result())
                    except Exception as exc: results.append({"provider": PROVIDERS[name]["name"], "error": str(exc)})
            manifest = merkle_manifest(results)
            pipeline = {**manifest, "run_id": str(uuid.uuid4()),
                        "root_commitment": manifest["root"],
                        "normalized_results": [{"provider": str(x.get("provider", "")), "model": str(x.get("model", "")), "text": str(x.get("text", "")), "error": str(x.get("error", "")), "citations": x.get("citations", []) if isinstance(x.get("citations", []), list) else []} for x in sorted(results, key=lambda item: (str(item.get("provider", "")), str(item.get("model", ""))))],
                        "created_at": datetime.now(timezone.utc).isoformat(),
                        "requested_engines": selected, "successful": sum(1 for x in results if x.get("text")),
                        "failed": sum(1 for x in results if x.get("error"))}
            with LOCK:
                PIPELINE_LAST.clear()
                PIPELINE_LAST.update(pipeline)
            entry = {
                "id": str(uuid.uuid4()),
                "time": datetime.now(timezone.utc).isoformat(),
                "provider": provider,
                "engines": selected,
                "mode": mode,
                "prompt": prompt[:8000],
            }
            with LOCK:
                HISTORY.append(entry)
                del HISTORY[:-100]
            self.send_json(200, {"workflow": "unified-merkle-pipeline", "results": results, "pipeline": {k: v for k, v in pipeline.items() if k != "normalized_results"}, "synthesized": False})
        elif route == "/api/pipeline/verify":
            with LOCK:
                stored = dict(PIPELINE_LAST) if PIPELINE_LAST else None
            if not stored:
                self.send_json(400, {"error": "No pipeline run is available to verify yet."})
                return
            # Recompute from the server-retained normalized result records.
            rebuilt = merkle_manifest(stored.get("normalized_results", []))
            valid = rebuilt["root"] == stored.get("root_commitment") == stored.get("root")
            self.send_json(200, {"valid": valid, "computed_root": rebuilt["root"], "stored_root": stored.get("root_commitment")})
        elif route == "/api/notes":
            note_text = str(data.get("text", "")).strip()
            if not note_text:
                self.send_json(400, {"error": "Note cannot be empty"})
                return
            note = {"id": str(uuid.uuid4()), "text": note_text[:8000],
                    "created_at": datetime.now(timezone.utc).isoformat()}
            with LOCK:
                NOTES.append(note)
                del NOTES[:-100]
            self.send_json(201, {"saved": True, "note": note})
        elif route == "/api/neuro-sim":
            try:
                layers = data.get("layers", [])
                if not isinstance(layers, list) or len(layers) != 5:
                    raise ValueError("Provide exactly five layer values.")
                layers = [float(x) for x in layers]
                threshold, decay, feedback = float(data.get("threshold", 4.5)), float(data.get("decay", .1)), float(data.get("feedback", .3))
                if any(not 0 <= x <= 2 for x in layers) or not .1 <= threshold <= 10 or not 0 <= decay <= 1 or not 0 <= feedback <= 1:
                    raise ValueError("Layer values must be 0–2, threshold 0.1–10, and decay/feedback 0–1.")
                delta5 = sum(layers)
                load = 0.0
                peak = 0.0
                pops = []
                omega = 0.0
                for t in range(1, 101):
                    drive = delta5 * (0.65 + 0.35 * ((t % 17) / 16)) / 5
                    load = max(0.0, load * (1 - decay) + drive - feedback * omega * .08)
                    peak = max(peak, load)
                    if load >= threshold:
                        pops.append(t)
                        omega = max(0.0, load - threshold)
                        load = 0.0
                    else:
                        omega = omega * (1 - feedback) + load * feedback
                raw = str(data.get("sequence", ""))[:4000]
                words = re.findall(r"[A-Za-zÀ-ÿ0-9']+", raw.upper())[:120]
                known = {"POP":"percussive marker", "DELTA":"change candidate", "FUEGA":"phonetic resemblance candidate", "PIN":"pulse candidate", "FUEGAMUNO":"unknown payload", "DERKA":"unknown payload", "DULOP":"unknown payload", "BAM":"percussive marker", "CHOP":"percussive marker", "LUEGS":"unknown payload", "BIN":"binary association candidate", "NOCHE":"Spanish word: night"}
                tokens = []
                for word in words:
                    syllables = max(1, len(re.findall(r"[AEIOUÁÉÍÓÚÜY]+", word)))
                    tokens.append({"token": word, "classification": known.get(word, "unclassified token"), "syllables": syllables, "weight": round(1 + .25 * syllables, 2)})
                result = {"delta5":delta5,"threshold":threshold,"peak_load":peak,"pop_events":pops,"omega_output":omega,"state":"RELEASED / STABILIZED" if pops else "ACCUMULATING","timestamp":datetime.now(timezone.utc).isoformat(),"tokens":tokens,"scripture_reference":str(data.get("scripture", ""))[:300]}
                self.send_json(200, result)
            except (TypeError, ValueError) as exc:
                self.send_json(400, {"error":str(exc)})
        elif route == "/api/neuro-consensus":
            simulation = data.get("simulation")
            if not isinstance(simulation, dict):
                self.send_json(400, {"error": "Run the simulation and provide its result object."})
                return
            # Accept only the known, bounded simulation fields; never forward arbitrary client data.
            safe_packet = {
                "delta5": simulation.get("delta5"),
                "threshold": simulation.get("threshold"),
                "peak_load": simulation.get("peak_load"),
                "pop_events": simulation.get("pop_events", []),
                "omega_output": simulation.get("omega_output"),
                "state": str(simulation.get("state", ""))[:80],
                "tokens": simulation.get("tokens", [])[:120] if isinstance(simulation.get("tokens", []), list) else [],
                "scripture_reference": str(simulation.get("scripture_reference", ""))[:300],
            }
            prompt = (
                "Review this deterministic, non-clinical software simulation packet. "
                "It is not physiological data, a neural implant, a diagnosis, or evidence about a person's mental state. "
                "Do not infer health, emotion, intent, spirituality, or brain activity. "
                "Explain (1) what the numeric model does, (2) assumptions and possible mathematical weaknesses, "
                "(3) edge cases or tests worth running, and (4) what cannot be concluded. "
                "Treat token labels and any scripture reference as user-supplied annotations, not measurements or proof. "
                "Be concise and distinguish facts from suggestions.\n\nSIMULATION PACKET:\n"
                + json.dumps(safe_packet, ensure_ascii=False)[:12000]
            )
            with LOCK:
                connected = [name for name in PROVIDERS if KEYS.get(name)]
            if not connected:
                self.send_json(400, {"error": "No AI engines are connected. Configure at least one provider API key first."})
                return
            from concurrent.futures import ThreadPoolExecutor, as_completed
            results = []
            with ThreadPoolExecutor(max_workers=min(12, len(connected))) as pool:
                futures = {pool.submit(call_provider, name, prompt, "NeuroReserve simulation review", "simulation"): name for name in connected}
                for future in as_completed(futures):
                    name = futures[future]
                    try:
                        results.append(future.result())
                    except Exception as exc:
                        results.append({"provider": PROVIDERS[name]["name"], "error": str(exc)[:500]})
            self.send_json(200, {"requested": len(connected), "completed": sum(1 for x in results if x.get("text")), "results": results, "same_packet": True})
        elif route == "/api/bond-sim":
            try:
                bond_type = str(data.get("bond_type", "U.S. Treasury"))[:80]
                principal = float(data.get("principal", 0))
                annual_yield = float(data.get("annual_yield_percent", 0))
                years = int(data.get("years", 1))
                monthly = float(data.get("monthly_contribution", 0))
                frequency = int(data.get("compounding_per_year", 12))
                allowed = {"U.S. Treasury", "Municipal bond", "Corporate bond", "Bond fund / ETF (simplified yield model)"}
                if bond_type not in allowed:
                    raise ValueError("Choose a supported bond category.")
                if not (0 <= principal <= 1e12 and 0 <= annual_yield <= 50 and 1 <= years <= 50 and 0 <= monthly <= 1e9 and frequency in {1, 2, 4, 12}):
                    raise ValueError("Use principal $0–$1 trillion, yield 0–50%, period 1–50 years, monthly contribution $0–$1 billion, and a supported compounding frequency.")
                monthly_rate = (1 + annual_yield / 100 / frequency) ** (frequency / 12) - 1
                value = principal
                total_contributions = principal
                yearly = []
                for month in range(1, years * 12 + 1):
                    value = value * (1 + monthly_rate) + monthly
                    total_contributions += monthly
                    if month % 12 == 0:
                        yearly.append({"year": month // 12, "value": round(value, 2)})
                result = {
                    "schema": "iwonder.bond-growth.v1",
                    "bond_type": bond_type, "principal": round(principal, 2),
                    "annual_yield_percent": annual_yield, "years": years,
                    "monthly_contribution": round(monthly, 2),
                    "compounding_per_year": frequency,
                    "ending_value": round(value, 2),
                    "total_contributions": round(total_contributions, 2),
                    "estimated_growth": round(value - total_contributions, 2),
                    "yearly": yearly, "label": "ILLUSTRATIVE SIMULATION ONLY",
                    "created_at": datetime.now(timezone.utc).isoformat()
                }
                # Seal the complete scenario as a first-class pipeline leaf.
                bond_record = {
                    "provider": "Bond Growth Engine",
                    "model": "bond-growth-v1",
                    "text": json.dumps(result, ensure_ascii=False, sort_keys=True, separators=(",", ":")),
                    "error": "",
                    "citations": []
                }
                with LOCK:
                    existing = list(PIPELINE_LAST.get("normalized_results", [])) if PIPELINE_LAST else []
                    # Replace the prior bond leaf so the latest scenario is the current bond-engine state.
                    existing = [x for x in existing if x.get("provider") != "Bond Growth Engine"]
                    existing.append(bond_record)
                    manifest = merkle_manifest(existing)
                    pipeline = {
                        **manifest,
                        "run_id": PIPELINE_LAST.get("run_id", str(uuid.uuid4())) if PIPELINE_LAST else str(uuid.uuid4()),
                        "root_commitment": manifest["root"],
                        "normalized_results": sorted(existing, key=lambda x: (str(x.get("provider", "")), str(x.get("model", "")))),
                        "created_at": datetime.now(timezone.utc).isoformat(),
                        "requested_engines": list(PIPELINE_LAST.get("requested_engines", [])) if PIPELINE_LAST else [],
                        "successful": sum(1 for x in existing if x.get("text") and not x.get("error")),
                        "failed": sum(1 for x in existing if x.get("error")),
                        "includes_bond_engine": True
                    }
                    PIPELINE_LAST.clear()
                    PIPELINE_LAST.update(pipeline)
                    # Return the exact leaf hash from the freshly generated manifest.
                    leaf = next(x for x in manifest["leaves"] if x["provider"] == "Bond Growth Engine")
                result["leaf_sha256"] = leaf["sha256"]
                result["merkle_root"] = manifest["root"]
                result["pipeline"] = {k: v for k, v in pipeline.items() if k != "normalized_results"}
                self.send_json(200, result)
            except (TypeError, ValueError, OverflowError) as exc:
                self.send_json(400, {"error": str(exc) or "Invalid bond simulation inputs."})
        elif route == "/api/deer-sim":
            try:
                starting = float(data.get("starting_capital", 0))
                rate = float(data.get("monthly_rate_percent", 0))
                cycles = int(data.get("cycles", 1))
                if not (0 <= starting <= 1e15 and -50 <= rate <= 100 and 1 <= cycles <= 1000):
                    raise ValueError("Starting capital must be 0–1 quadrillion, rate -50% to 100%, and cycles 1–1000.")
                ending = starting * ((1 + rate / 100) ** cycles)
                result = {"id": str(uuid.uuid4()), "starting_capital": round(starting, 2), "monthly_rate_percent": rate, "cycles": cycles, "ending_balance": round(ending, 2), "change": round(ending-starting, 2), "label": "SIMULATION ONLY", "created_at": datetime.now(timezone.utc).isoformat()}
                with LOCK:
                    DEER_RUNS.append(result)
                    del DEER_RUNS[:-100]
                self.send_json(200, result)
            except (TypeError, ValueError, OverflowError) as exc:
                self.send_json(400, {"error": str(exc) or "Invalid simulation inputs."})
        else:
            self.send_json(404, {"error": "Not found"})


def main():
    parser = argparse.ArgumentParser(description="Run iWonder with multiple AI providers.")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8765)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    server = ThreadingHTTPServer((args.host, args.port), Handler)
    print(f"{APP} {VERSION} running at http://{args.host}:{args.port}")
    print("Engines: 11 provider adapters. API keys are RAM-only. Ctrl+C to stop.")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nStopping iWonder.")
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
