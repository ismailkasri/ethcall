const dns = require('dns');
dns.setDefaultResultOrder('ipv4first');

require('dotenv').config();
const http = require('http');
const axios = require('axios');

// ==================== Configuration ====================
const TELEGRAM_BOT_TOKEN = process.env.TELEGRAM_BOT_TOKEN;
const TELEGRAM_CHAT_ID = process.env.TELEGRAM_CHAT_ID;
const ETH_RPC_URL = process.env.ETH_RPC_URL;
const PORT = process.env.PORT || 10000;

if (!TELEGRAM_BOT_TOKEN || !TELEGRAM_CHAT_ID || !ETH_RPC_URL) {
  console.error('❌ Missing required environment variables: TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID, ETH_RPC_URL');
  process.exit(1);
}

const SCAN_INTERVAL_MS = 85 * 1000;            // 85 seconds
const TRACKER_INTERVAL_MS = 85 * 1000;         // 85 seconds
const SLEEP_DURATION_MS = 15 * 60 * 1000;      // 15 minutes
const MAX_TRACKED_AGE_MS = 24 * 60 * 60 * 1000; // Prune tracked tokens after 24h
const DEX_CHUNK_SIZE = 5;                      // Small chunks prevent DexScreener's 30-pair cap truncation

const WETH_ADDRESS = '0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2';
const IGNORED_TOKENS = new Set([
  WETH_ADDRESS,
  '0x0000000000000000000000000000000000000000', // Native ETH (e.g. Uniswap V4)
  '0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee', // Native ETH placeholder
  '0xdac17f958d2ee523a2206206994597c13d831ec7', // USDT
  '0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48', // USDC
  '0x6b175474e89094c44da98b954eedeac495271d0f', // DAI
  '0x2260fac5e5542a773aa44fbcfedf7c193bc2c599', // WBTC
]);

const BURN_ADDRESSES = new Set([
  '0x0000000000000000000000000000000000000000',
  '0x000000000000000000000000000000000000dead',
  '0x0000000000000000000000000000000000000001',
  '0xdead000000000000000042069420694206942069',
]);

const MILESTONES = [1.5, 2, 3, 5, 10, 15, 20, 30, 50, 100];

const DEX_HEADERS = {
  'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36',
  'Accept': 'application/json',
};

const GECKO_HEADERS = {
  'User-Agent': 'Mozilla/5.0',
  'Accept': 'application/json;version=20230302',
};

// ==================== State ====================
let isSleeping = false;
let sleepTimeout = null;
let isScanning = false;
let isTracking = false;
let dexCooldownUntil = 0;
let geckoCooldownUntil = 0;

const alertedTokens = new Set(); // Lowercase contract addresses
const trackedTokens = new Map(); // Lowercase address -> { symbol, address, pairAddress, entryMc, alertedAt, messageId, lastMilestone }

// ==================== HTTP Keep-Alive Server ====================
const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'application/json' });
  res.end(JSON.stringify({
    status: 'running',
    chain: 'ethereum',
    isSleeping,
    alertedCount: alertedTokens.size,
    trackedCount: trackedTokens.size,
    timestamp: new Date().toISOString(),
  }));
});

server.listen(PORT, () => {
  console.log(`🌐 Keep-alive HTTP server listening on port ${PORT}`);
});

// ==================== Infura RPC Rate Limiter (Max 4 req/sec) ====================
class RpcRateLimiter {
  constructor(maxRequests = 4, windowMs = 1000) {
    this.maxRequests = maxRequests;
    this.windowMs = windowMs;
    this.timestamps = [];
    this.queue = Promise.resolve();
  }

  schedule(fn) {
    const task = this.queue.then(async () => {
      const now = Date.now();
      this.timestamps = this.timestamps.filter((ts) => now - ts < this.windowMs);

      if (this.timestamps.length >= this.maxRequests) {
        const waitMs = this.windowMs - (now - this.timestamps[0]) + 30;
        await sleep(waitMs);
      }

      this.timestamps.push(Date.now());
      return fn();
    });

    this.queue = task.catch(() => {});
    return task;
  }
}

const rpcLimiter = new RpcRateLimiter(4, 1000);

// ==================== Helpers ====================
function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function escapeHtml(text = '') {
  return String(text)
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;');
}

function formatUsd(num) {
  const n = Number(num || 0);
  if (n >= 1_000_000) return `$${(n / 1_000_000).toFixed(2)}M`;
  if (n >= 1_000) return `$${(n / 1_000).toFixed(1)}K`;
  return `$${n.toFixed(0)}`;
}

function formatCompactNumber(num) {
  const n = Number(num || 0);
  if (n >= 1_000_000) return `${(n / 1_000_000).toFixed(2)}M`;
  if (n >= 1_000) return `${(n / 1_000).toFixed(1)}K`;
  return `${n.toFixed(0)}`;
}

function formatElapsed(ms) {
  const totalMins = Math.max(1, Math.round(ms / 60000));
  if (totalMins < 60) return `${totalMins}m`;
  const hours = Math.floor(totalMins / 60);
  const mins = totalMins % 60;
  return mins > 0 ? `${hours}h ${mins}m` : `${hours}h`;
}

function isValidEthAddress(addr) {
  return typeof addr === 'string' && /^0x[a-fA-F0-9]{40}$/.test(addr);
}

function extractTokenFromGeckoId(id) {
  if (typeof id !== 'string') return null;
  const cleaned = id.replace(/^eth_/i, '');
  return isValidEthAddress(cleaned) ? cleaned.toLowerCase() : null;
}

function normalizeGeckoPoolToPair(pool, targetAddress) {
  const attrs = pool?.attributes;
  if (!attrs || !attrs.address) return null;

  const createdMs = attrs.pool_created_at ? Date.parse(attrs.pool_created_at) : 0;
  const rawName = (attrs.name || 'UNKNOWN / WETH').split('/')[0].trim();

  return {
    chainId: 'ethereum',
    pairAddress: attrs.address,
    pairCreatedAt: Number.isFinite(createdMs) ? createdMs : 0,
    marketCap: Number(attrs.market_cap_usd || attrs.fdv_usd || 0),
    fdv: Number(attrs.fdv_usd || 0),
    liquidity: { usd: Number(attrs.reserve_in_usd || 0) },
    volume: { h1: Number(attrs.volume_usd?.h1 || 0) },
    txns: {
      h1: {
        buys: Number(attrs.transactions?.h1?.buys || 0),
        sells: Number(attrs.transactions?.h1?.sells || 0),
      },
    },
    baseToken: {
      address: targetAddress,
      name: rawName,
      symbol: rawName,
    },
    _targetToken: {
      address: targetAddress,
      name: rawName,
      symbol: rawName,
    },
  };
}

// ==================== DexScreener & GeckoTerminal APIs with 429 Protection ====================
async function dexGet(url) {
  if (Date.now() < dexCooldownUntil) {
    const waitSec = Math.ceil((dexCooldownUntil - Date.now()) / 1000);
    console.warn(`⏳ DexScreener cooldown active (${waitSec}s remaining)`);
    return null;
  }

  try {
    const res = await axios.get(url, {
      headers: DEX_HEADERS,
      timeout: 15000,
    });
    return res.data;
  } catch (err) {
    if (err.response && err.response.status === 429) {
      const retryAfter = Number(err.response.headers['retry-after']) || 30;
      dexCooldownUntil = Date.now() + retryAfter * 1000;
      console.warn(`⚠️ DexScreener 429 Rate Limited! Cooling down for ${retryAfter}s.`);
      return null;
    }
    console.error(`⚠️ DexScreener error (${url}):`, err.message);
    return null;
  }
}

async function geckoGet(url) {
  if (Date.now() < geckoCooldownUntil) {
    const waitSec = Math.ceil((geckoCooldownUntil - Date.now()) / 1000);
    console.warn(`⏳ GeckoTerminal cooldown active (${waitSec}s remaining)`);
    return null;
  }

  try {
    const res = await axios.get(url, {
      headers: GECKO_HEADERS,
      timeout: 15000,
    });
    return res.data;
  } catch (err) {
    if (err.response && err.response.status === 429) {
      const retryAfter = Number(err.response.headers['retry-after']) || 60;
      geckoCooldownUntil = Date.now() + retryAfter * 1000;
      console.warn(`⚠️ GeckoTerminal 429 Rate Limited! Cooling down for ${retryAfter}s.`);
      return null;
    }
    console.error(`⚠️ GeckoTerminal error (${url}):`, err.message);
    return null;
  }
}

// ==================== Infura RPC Calls ====================
async function rpcEthCall(to, data) {
  return rpcLimiter.schedule(async () => {
    const res = await axios.post(
      ETH_RPC_URL,
      {
        jsonrpc: '2.0',
        id: Date.now(),
        method: 'eth_call',
        params: [{ to, data }, 'latest'],
      },
      {
        headers: { 'Content-Type': 'application/json' },
        timeout: 15000,
      }
    );

    if (res.data?.error) {
      throw new Error(`RPC Error: ${res.data.error.message}`);
    }
    return res.data?.result;
  });
}

async function getDevHoldingViaRpc(tokenAddress, creatorAddress) {
  if (!isValidEthAddress(creatorAddress) || BURN_ADDRESSES.has(creatorAddress.toLowerCase())) {
    return null;
  }

  // totalSupply() -> 0x18160ddd
  // balanceOf(address) -> 0x70a08231 + 32-byte padded address
  const paddedCreator = creatorAddress.toLowerCase().replace('0x', '').padStart(64, '0');
  const balanceCallData = `0x70a08231${paddedCreator}`;

  const [totalSupplyHex, devBalanceHex] = await Promise.all([
    rpcEthCall(tokenAddress, '0x18160ddd'),
    rpcEthCall(tokenAddress, balanceCallData),
  ]);

  if (!totalSupplyHex || totalSupplyHex === '0x' || !devBalanceHex || devBalanceHex === '0x') {
    return null;
  }

  const totalSupply = BigInt(totalSupplyHex);
  const devBalance = BigInt(devBalanceHex);

  if (totalSupply <= 0n) return null;

  const devPct = Number((devBalance * 10000n) / totalSupply) / 100;
  return {
    devBalance,
    devPct,
    label: devBalance === 0n || devPct < 0.01 ? 'Sold ✅' : `${devPct.toFixed(2)}% ✅`,
  };
}

// ==================== Telegram API ====================
async function sendTelegramMessage(text, replyToMessageId = null) {
  const payload = {
    chat_id: TELEGRAM_CHAT_ID,
    text,
    parse_mode: 'HTML',
    disable_web_page_preview: true,
  };

  if (replyToMessageId) {
    payload.reply_to_message_id = replyToMessageId;
  }

  try {
    const res = await axios.post(
      `https://api.telegram.org/bot${TELEGRAM_BOT_TOKEN}/sendMessage`,
      payload,
      { timeout: 15000 }
    );
    return res.data?.result || null;
  } catch (err) {
    console.error('❌ Telegram sendMessage failed:', err.response?.data || err.message);
    return null;
  }
}

// ==================== Gate 1: Discovery & Full Evaluation ====================
async function fetchCandidateAddresses() {
  const [boosts, profiles, geckoNew, geckoTrending, searchWeth] = await Promise.all([
    dexGet('https://api.dexscreener.com/token-boosts/latest/v1'),
    dexGet('https://api.dexscreener.com/token-profiles/latest/v1'),
    geckoGet('https://api.geckoterminal.com/api/v2/networks/eth/new_pools'),
    geckoGet('https://api.geckoterminal.com/api/v2/networks/eth/trending_pools'),
    dexGet('https://api.dexscreener.com/latest/dex/search?q=WETH'),
  ]);

  const addressSet = new Set();
  const geckoPoolsMap = new Map();

  const addAddress = (addr, geckoPool = null) => {
    if (!isValidEthAddress(addr)) return;
    const lower = addr.toLowerCase();
    if (IGNORED_TOKENS.has(lower) || alertedTokens.has(lower)) return;
    addressSet.add(lower);
    if (geckoPool && !geckoPoolsMap.has(lower)) {
      geckoPoolsMap.set(lower, geckoPool);
    }
  };

  // 1. DexScreener boosts & profiles (Ethereum only)
  if (Array.isArray(boosts)) {
    for (const item of boosts) {
      if (item.chainId === 'ethereum') addAddress(item.tokenAddress);
    }
  }

  if (Array.isArray(profiles)) {
    for (const item of profiles) {
      if (item.chainId === 'ethereum') addAddress(item.tokenAddress);
    }
  }

  // 2. GeckoTerminal newest Ethereum pools
  if (geckoNew && Array.isArray(geckoNew.data)) {
    for (const pool of geckoNew.data) {
      const baseAddr = extractTokenFromGeckoId(pool.relationships?.base_token?.data?.id);
      const quoteAddr = extractTokenFromGeckoId(pool.relationships?.quote_token?.data?.id);
      if (baseAddr) addAddress(baseAddr, pool);
      if (quoteAddr) addAddress(quoteAddr, pool);
    }
  }

  // 3. GeckoTerminal trending Ethereum pools
  if (geckoTrending && Array.isArray(geckoTrending.data)) {
    for (const pool of geckoTrending.data) {
      const baseAddr = extractTokenFromGeckoId(pool.relationships?.base_token?.data?.id);
      const quoteAddr = extractTokenFromGeckoId(pool.relationships?.quote_token?.data?.id);
      if (baseAddr) addAddress(baseAddr, pool);
      if (quoteAddr) addAddress(quoteAddr, pool);
    }
  }

  // 4. DexScreener WETH search fallback
  if (searchWeth && Array.isArray(searchWeth.pairs)) {
    for (const pair of searchWeth.pairs) {
      if (pair.chainId !== 'ethereum') continue;
      const baseAddr = pair.baseToken?.address?.toLowerCase();
      const quoteAddr = pair.quoteToken?.address?.toLowerCase();

      if (baseAddr && baseAddr !== WETH_ADDRESS) {
        addAddress(baseAddr);
      } else if (quoteAddr && quoteAddr !== WETH_ADDRESS) {
        addAddress(quoteAddr);
      }
    }
  }

  return {
    candidates: Array.from(addressSet).slice(0, 30),
    geckoPoolsMap,
  };
}

function recordPairsIntoMap(pairs, targetSet, bestPairs) {
  for (const pair of pairs) {
    if (!pair || pair.chainId !== 'ethereum') continue;

    const baseAddr = pair.baseToken?.address?.toLowerCase();
    const quoteAddr = pair.quoteToken?.address?.toLowerCase();

    let matchedAddr = null;
    let targetToken = null;

    if (baseAddr && targetSet.has(baseAddr)) {
      matchedAddr = baseAddr;
      targetToken = pair.baseToken;
    } else if (quoteAddr && targetSet.has(quoteAddr)) {
      matchedAddr = quoteAddr;
      targetToken = pair.quoteToken;
    }

    if (!matchedAddr || !targetToken) continue;

    const existing = bestPairs.get(matchedAddr);
    const currLp = Number(pair.liquidity?.usd || 0);
    const prevLp = existing ? Number(existing.liquidity?.usd || 0) : -1;

    if (currLp > prevLp) {
      bestPairs.set(matchedAddr, { ...pair, _targetToken: targetToken });
    }
  }
}

async function fetchBestDexPairs(candidates, geckoPoolsMap) {
  const bestPairs = new Map();
  const candidateSet = new Set(candidates);

  // Query DexScreener /tokens/v1/ethereum in chunks of 5 so the 30-pair limit never drops tokens
  for (let i = 0; i < candidates.length; i += DEX_CHUNK_SIZE) {
    const chunk = candidates.slice(i, i + DEX_CHUNK_SIZE);
    const raw = await dexGet(`https://api.dexscreener.com/tokens/v1/ethereum/${chunk.join(',')}`);
    const pairs = Array.isArray(raw) ? raw : Array.isArray(raw?.pairs) ? raw.pairs : [];

    recordPairsIntoMap(pairs, candidateSet, bestPairs);

    // If a chunk was crowded (>= 25 pairs) and missed a token, fetch that missing token individually
    if (pairs.length >= 25) {
      for (const addr of chunk) {
        if (!bestPairs.has(addr)) {
          await sleep(150);
          const singleRaw = await dexGet(`https://api.dexscreener.com/tokens/v1/ethereum/${addr}`);
          const singlePairs = Array.isArray(singleRaw) ? singleRaw : Array.isArray(singleRaw?.pairs) ? singleRaw.pairs : [];
          recordPairsIntoMap(singlePairs, candidateSet, bestPairs);
        }
      }
    }

    if (i + DEX_CHUNK_SIZE < candidates.length) {
      await sleep(150);
    }
  }

  // Fallback to GeckoTerminal pool data for any brand-new token not yet indexed on DexScreener
  for (const addr of candidates) {
    if (!bestPairs.has(addr) && geckoPoolsMap.has(addr)) {
      const normalized = normalizeGeckoPoolToPair(geckoPoolsMap.get(addr), addr);
      if (normalized) {
        bestPairs.set(addr, normalized);
      }
    }
  }

  return bestPairs;
}

function passesGoldenFilter(pair) {
  if (!pair || pair.chainId !== 'ethereum') return false;
  if (!pair.pairCreatedAt) return false;

  // Age between 15 minutes and 240 minutes (4 hours)
  const ageMinutes = (Date.now() - Number(pair.pairCreatedAt)) / 60000;
  if (ageMinutes < 15 || ageMinutes > 240) return false;

  // At least 15 buys in the last hour (strict buys > sells removed)
  const buys = Number(pair.txns?.h1?.buys || 0);
  if (buys < 15) return false;

  // 1h volume >= $15,000
  const vol1h = Number(pair.volume?.h1 || 0);
  if (vol1h < 15000) return false;

  // Liquidity >= $10,000
  const lpUsd = Number(pair.liquidity?.usd || 0);
  if (lpUsd < 10000) return false;

  return true;
}

// ==================== Gate 2: GoPlus Security + Infura RPC ====================
async function checkTokenSecurity(tokenAddress, pairAddress) {
  const lowerToken = tokenAddress.toLowerCase();
  const url = `https://api.gopluslabs.io/api/v1/token_security/1?contract_addresses=${lowerToken}`;

  let goPlusData;
  try {
    const res = await axios.get(url, { timeout: 15000 });
    goPlusData = res.data?.result?.[lowerToken];
  } catch (err) {
    console.error(`⚠️ GoPlus API error for ${lowerToken}:`, err.message);
    return null;
  }

  if (!goPlusData) return null;

  // Basic contract safety flags
  if (goPlusData.is_honeypot !== '0') return null;
  if (goPlusData.is_open_source !== '1') return null;
  if (goPlusData.is_mintable === '1') return null;
  if (goPlusData.cannot_sell_all === '1') return null;

  // Tax checks (<= 5%)
  if (goPlusData.buy_tax === undefined || goPlusData.buy_tax === '' || goPlusData.sell_tax === undefined || goPlusData.sell_tax === '') {
    return null;
  }
  const buyTaxPct = Number(goPlusData.buy_tax) * 100;
  const sellTaxPct = Number(goPlusData.sell_tax) * 100;
  if (Number.isNaN(buyTaxPct) || Number.isNaN(sellTaxPct) || buyTaxPct < 0 || sellTaxPct < 0 || buyTaxPct > 5 || sellTaxPct > 5) {
    return null;
  }

  // Holders concentration check (exclude LP & burn addresses)
  if (!Array.isArray(goPlusData.holders) || goPlusData.holders.length === 0) {
    return null;
  }

  const lpAddresses = new Set();
  if (pairAddress) lpAddresses.add(pairAddress.toLowerCase());
  if (Array.isArray(goPlusData.dex)) {
    for (const d of goPlusData.dex) {
      if (d.pair) lpAddresses.add(d.pair.toLowerCase());
    }
  }

  const filteredHolders = goPlusData.holders.filter((h) => {
    const addr = (h.address || '').toLowerCase();
    const tag = (h.tag || '').toLowerCase();
    if (!addr || BURN_ADDRESSES.has(addr) || lpAddresses.has(addr)) return false;
    if (/uniswap|sushiswap|pancake|liquidity|pool|\blp\b|\bpair\b|burn|dead|null/.test(tag)) return false;
    return true;
  });

  if (filteredHolders.length === 0) return null;

  filteredHolders.sort((a, b) => Number(b.percent || 0) - Number(a.percent || 0));

  const top1Pct = Number(filteredHolders[0].percent || 0) * 100;
  const top10Pct = filteredHolders
    .slice(0, 10)
    .reduce((sum, h) => sum + Number(h.percent || 0) * 100, 0);

  if (top1Pct > 5 || top10Pct > 27) return null;

  // Dev Holding via Infura RPC
  const devResult = await getDevHoldingViaRpc(lowerToken, goPlusData.creator_address);
  if (!devResult || devResult.devPct > 5) return null;

  return {
    buyTaxPct,
    sellTaxPct,
    top1Pct,
    top10Pct,
    devStatus: devResult.label,
  };
}

// ==================== Alert Builder & Sleep Trigger ====================
function buildAlertMessage(pair, security) {
  const target = pair._targetToken || pair.baseToken;
  const tokenAddress = target.address;
  const name = escapeHtml(target.name || 'Unknown');
  const symbol = escapeHtml(target.symbol || 'UNKNOWN');
  const mc = Number(pair.marketCap || pair.fdv || 0);
  const lp = Number(pair.liquidity?.usd || 0);
  const vol1h = Number(pair.volume?.h1 || 0);
  const ageMins = Math.round((Date.now() - Number(pair.pairCreatedAt)) / 60000);
  const buys = Number(pair.txns?.h1?.buys || 0);
  const sells = Number(pair.txns?.h1?.sells || 0);

  const uniswapUrl = `https://app.uniswap.org/swap?outputCurrency=${tokenAddress}&chain=ethereum`;
  const dexScreenerUrl = `https://dexscreener.com/ethereum/${tokenAddress}`;
  const dexToolsUrl = `https://www.dextools.io/app/en/ether/pair-explorer/${pair.pairAddress}`;
  const etherscanUrl = `https://etherscan.io/token/${tokenAddress}`;

  return [
    `🔵🚨 <b>ETHEREUM ALPHA ALERT!</b> 🚨🔵`,
    ``,
    `🪙 <b>Token:</b> ${name} (<b>$${symbol}</b>)`,
    `💰 <b>MC:</b> ${formatUsd(mc)}  |  ⏱ <b>Age:</b> ${ageMins}m`,
    `💧 <b>LP:</b> ${formatUsd(lp)}  |  📊 <b>Vol 1h:</b> ${formatUsd(vol1h)}`,
    `🟢 <b>Buys/Sells (1h):</b> ${buys} / ${sells}`,
    `🛡 <b>Buy/Sell Tax:</b> ${security.buyTaxPct.toFixed(1)}% / ${security.sellTaxPct.toFixed(1)}%`,
    `🐋 <b>Top 10:</b> ${security.top10Pct.toFixed(1)}%  |  <b>Top 1:</b> ${security.top1Pct.toFixed(2)}%`,
    `👨‍💻 <b>Dev:</b> ${security.devStatus}`,
    ``,
    `📋 <b>CA:</b> <code>${tokenAddress}</code>`,
    ``,
    `🔗 <a href="${uniswapUrl}">Uniswap</a> | <a href="${dexScreenerUrl}">DexScreener</a> | <a href="${dexToolsUrl}">DEXTools</a> | <a href="${etherscanUrl}">Etherscan</a>`,
  ].join('\n');
}

function activateSleepMode() {
  isSleeping = true;
  if (sleepTimeout) clearTimeout(sleepTimeout);

  console.log('😴 Alert sent! Entering 15-minute full scan sleep to conserve Infura RPC...');
  sleepTimeout = setTimeout(() => {
    isSleeping = false;
    console.log('⏰ 15-minute sleep ended. Resuming Ethereum Alpha scanning...');
  }, SLEEP_DURATION_MS);
}

// ==================== Main Scanner Loop ====================
async function runScanner() {
  if (isSleeping || isScanning) return;
  isScanning = true;

  try {
    console.log('🔍 Scanning Ethereum Mainnet for fresh Alpha tokens...');
    const { candidates, geckoPoolsMap } = await fetchCandidateAddresses();
    if (candidates.length === 0) {
      console.log('ℹ️ No new Ethereum candidates found.');
      return;
    }

    console.log(`🔎 Evaluating all ${candidates.length} discovered Ethereum candidate(s)...`);

    const bestPairs = await fetchBestDexPairs(candidates, geckoPoolsMap);

    // Gate 1 filtering
    const gate1Passed = [];
    for (const [addr, pair] of bestPairs.entries()) {
      if (alertedTokens.has(addr)) continue;
      if (passesGoldenFilter(pair)) {
        gate1Passed.push(pair);
      }
    }

    console.log(`✅ Gate 1 passed: ${gate1Passed.length} token(s) out of ${bestPairs.size} evaluated.`);

    // Gate 2 security filtering (sequential to stop immediately on first valid alert)
    for (const pair of gate1Passed) {
      const target = pair._targetToken || pair.baseToken;
      const tokenAddr = target.address;
      const lowerAddr = tokenAddr.toLowerCase();

      if (alertedTokens.has(lowerAddr)) continue;

      try {
        const security = await checkTokenSecurity(tokenAddr, pair.pairAddress);
        if (!security) {
          console.log(`🚫 Gate 2 rejected: $${target.symbol} (${tokenAddr})`);
          continue;
        }

        const message = buildAlertMessage(pair, security);
        const sentMsg = await sendTelegramMessage(message);

        if (sentMsg) {
          const entryMc = Number(pair.marketCap || pair.fdv || 0);
          alertedTokens.add(lowerAddr);

          if (entryMc > 0) {
            trackedTokens.set(lowerAddr, {
              symbol: target.symbol || 'TOKEN',
              address: tokenAddr,
              pairAddress: pair.pairAddress,
              entryMc,
              alertedAt: Date.now(),
              messageId: sentMsg.message_id,
              lastMilestone: 1,
            });
          }

          console.log(`🚀 ALPHA ALERT SENT: $${target.symbol} (${tokenAddr})`);
          activateSleepMode();
          break; // Stop immediately after 1 alert to save Infura RPC & avoid spam
        }
      } catch (err) {
        console.error(`⚠️ Error checking token ${tokenAddr}:`, err.message);
      }
    }
  } catch (err) {
    console.error('❌ Scanner loop error:', err.message);
  } finally {
    isScanning = false;
  }
}

// ==================== Multiplier Tracker Loop ====================
async function runMultiplierTracker() {
  if (trackedTokens.size === 0 || isTracking) return;
  isTracking = true;

  try {
    const now = Date.now();

    // Prune expired tokens (> 24h)
    for (const [addr, info] of trackedTokens.entries()) {
      if (now - info.alertedAt > MAX_TRACKED_AGE_MS) {
        trackedTokens.delete(addr);
      }
    }

    if (trackedTokens.size === 0) return;

    const allAddresses = Array.from(trackedTokens.keys());
    const trackedSet = new Set(allAddresses);
    const bestPairs = new Map();

    // Query in chunks of 5 to avoid 30-pair cap
    for (let i = 0; i < allAddresses.length; i += DEX_CHUNK_SIZE) {
      const chunk = allAddresses.slice(i, i + DEX_CHUNK_SIZE);
      const raw = await dexGet(`https://api.dexscreener.com/tokens/v1/ethereum/${chunk.join(',')}`);
      const pairs = Array.isArray(raw) ? raw : Array.isArray(raw?.pairs) ? raw.pairs : [];

      recordPairsIntoMap(pairs, trackedSet, bestPairs);

      if (i + DEX_CHUNK_SIZE < allAddresses.length) {
        await sleep(150);
      }
    }

    for (const [addr, pair] of bestPairs.entries()) {
      const info = trackedTokens.get(addr);
      if (!info) continue;

      const currentMc = Number(pair.marketCap || pair.fdv || 0);
      if (currentMc <= 0 || info.entryMc <= 0) continue;

      const multiplier = currentMc / info.entryMc;

      // Find highest milestone reached beyond lastMilestone
      let highestReached = null;
      for (const m of MILESTONES) {
        if (m > info.lastMilestone && multiplier >= m) {
          highestReached = m;
        }
      }

      // Handle >100x in steps of 50x
      if (multiplier >= 150) {
        const step50 = Math.floor(multiplier / 50) * 50;
        if (step50 > info.lastMilestone) {
          highestReached = step50;
        }
      }

      if (highestReached) {
        info.lastMilestone = highestReached;
        const elapsed = formatElapsed(Date.now() - info.alertedAt);
        const symbol = escapeHtml(info.symbol);
        const updateMsg = `🔵 $${symbol} ${highestReached.toFixed(1)}x 💹 ${formatCompactNumber(info.entryMc)} ↗️ ${formatCompactNumber(currentMc)} in ${elapsed}`;

        await sendTelegramMessage(updateMsg, info.messageId);
        console.log(`📈 Multiplier Alert: ${updateMsg}`);
      }
    }
  } catch (err) {
    console.error('❌ Multiplier tracker error:', err.message);
  } finally {
    isTracking = false;
  }
}

// ==================== Boot ====================
console.log('🔵 Ethereum Alpha Bot initialized...');
runScanner();
setInterval(runScanner, SCAN_INTERVAL_MS);

// Offset multiplier tracker by 42s so it never hits DexScreener at the exact same second as the scanner
setTimeout(() => {
  runMultiplierTracker();
  setInterval(runMultiplierTracker, TRACKER_INTERVAL_MS);
}, 42 * 1000);
