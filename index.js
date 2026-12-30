const dns = require('dns');
dns.setDefaultResultOrder('ipv4first');

require('dotenv').config();
const http = require('http');
const axios = require('axios');
const { ethers } = require('ethers');

// ==================== Configuration ====================
const TELEGRAM_BOT_TOKEN = process.env.TELEGRAM_BOT_TOKEN;
const TELEGRAM_CHAT_ID = process.env.TELEGRAM_CHAT_ID;
const ETH_WSS_URL = process.env.ETH_WSS_URL;         // Chainstack Execution WSS Endpoint
const ETH_RPC_URL = process.env.ETH_RPC_URL;         // Chainstack Execution HTTPS Endpoint
const INFURA_RPC_URL = process.env.INFURA_RPC_URL;   // Infura HTTPS Endpoint (Optional Backup)
const PORT = process.env.PORT || 10000;

const RAW_RPC_URLS = [
  { label: 'ETH_RPC_URL', url: ETH_RPC_URL },
  { label: 'CHAINSTACK_RPC_URL', url: process.env.CHAINSTACK_RPC_URL },
  { label: 'INFURA_RPC_URL', url: INFURA_RPC_URL },
].filter((item) => item.url && item.url.trim().length > 0);

const WSS_ENDPOINTS = [
  { label: 'Chainstack WSS', url: ETH_WSS_URL || process.env.CHAINSTACK_WSS_URL },
  { label: 'Infura WSS', url: process.env.INFURA_WSS_URL },
].filter((item) => item.url && item.url.trim().length > 0);

if (!TELEGRAM_BOT_TOKEN || !TELEGRAM_CHAT_ID || RAW_RPC_URLS.length === 0) {
  console.error('❌ Missing required environment variables: TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID, and at least one HTTPS RPC (ETH_RPC_URL / INFURA_RPC_URL)');
  process.exit(1);
}

const SCAN_INTERVAL_MS = 85 * 1000;             // 85 seconds
const TRACKER_INTERVAL_MS = 85 * 1000;          // 85 seconds
const SLEEP_DURATION_MS = 15 * 60 * 1000;       // 15 minutes
const MAX_TOKEN_AGE_MS = 12 * 60 * 60 * 1000;   // Prune stale WSS cache after 12h
const MAX_TRACKED_AGE_MS = 24 * 60 * 60 * 1000; // Prune multiplier tracking after 24h
const DEX_CHUNK_SIZE = 5;                       // Prevent DexScreener 30-pair cap truncation

const UNISWAP_V2_FACTORY = '0x5C69bEe701ef814a2B6a3EDD4B1652CB9cc5aA6f';
const UNISWAP_V3_FACTORY = '0x1F98431c8aD98523631AE4a59f267346ea31F984';

const V2_PAIR_CREATED_TOPIC = ethers.id('PairCreated(address,address,address,uint256)');
const V3_POOL_CREATED_TOPIC = ethers.id('PoolCreated(address,address,uint24,int24,address)');
const V2_SWAP_TOPIC = ethers.id('Swap(address,uint256,uint256,uint256,uint256,address)');
const V3_SWAP_TOPIC = ethers.id('Swap(address,address,int256,int256,uint160,uint128,int24)');

const V2_IFACE = new ethers.Interface([
  'event PairCreated(address indexed token0, address indexed token1, address pair, uint256 allPairsLength)',
]);
const V3_IFACE = new ethers.Interface([
  'event PoolCreated(address indexed token0, address indexed token1, uint24 indexed fee, int24 tickSpacing, address pool)',
]);
const ABI_CODER = ethers.AbiCoder.defaultAbiCoder();

const WETH_ADDRESS = '0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2';
const QUOTE_TOKENS = new Set([
  WETH_ADDRESS,
  '0xdac17f958d2ee523a2206206994597c13d831ec7', // USDT
  '0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48', // USDC
  '0x6b175474e89094c44da98b954eedeac495271d0f', // DAI
]);

const IGNORED_TOKENS = new Set([
  ...QUOTE_TOKENS,
  '0x0000000000000000000000000000000000000000', // Native ETH (e.g. Uniswap V4)
  '0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee', // Native ETH placeholder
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

// ==================== HTTPS RPC Rate Limiter (Max 4 req/sec per provider) ====================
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

function detectProviderName(url, fallbackLabel) {
  const lower = url.toLowerCase();
  if (lower.includes('chainstack')) return 'Chainstack HTTPS';
  if (lower.includes('infura')) return 'Infura HTTPS';
  return fallbackLabel;
}

const seenRpcUrls = new Set();
const rpcPool = [];
for (const entry of RAW_RPC_URLS) {
  const cleanUrl = entry.url.trim();
  if (seenRpcUrls.has(cleanUrl)) continue;
  seenRpcUrls.add(cleanUrl);
  rpcPool.push({
    name: detectProviderName(cleanUrl, entry.label),
    url: cleanUrl,
    limiter: new RpcRateLimiter(4, 1000),
  });
}

let rpcRoundRobinIdx = 0;

// ==================== State ====================
let isSleeping = false;
let sleepTimeout = null;
let isScanning = false;
let isTracking = false;
let dexCooldownUntil = 0;
let geckoCooldownUntil = 0;

let wsProvider = null;
let wsEndpointIdx = 0;
let activeWssName = null;
let wsReconnectTimer = null;
let wsHeartbeatTimer = null;
let swapSyncTimer = null;
let currentSwapFilter = null;
let currentSwapListener = null;
let swapFilterDirty = false;
let lastBackfillAt = 0;

const alertedTokens = new Set(); // Lowercase contract addresses
const trackedTokens = new Map(); // Lowercase address -> { symbol, address, pairAddress, entryMc, alertedAt, messageId, lastMilestone }

// Real-time WSS caches
const wssDiscoveredTokens = new Map(); // tokenAddr -> { createdAt, swapBuys, lastSwapAt, pairAddress }
const watchedPools = new Map();        // poolAddr -> { tokenAddr, tokenIs0, isV3, createdAt }

// ==================== HTTP Keep-Alive Server ====================
const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'application/json' });
  res.end(JSON.stringify({
    name: 'ETH Alpha Alert',
    status: 'running',
    chain: 'ethereum',
    httpsProviders: rpcPool.map((p) => p.name),
    wssConnected: Boolean(wsProvider),
    activeWss: activeWssName,
    wssQueuedTokens: wssDiscoveredTokens.size,
    watchedPools: watchedPools.size,
    isSleeping,
    alertedCount: alertedTokens.size,
    trackedCount: trackedTokens.size,
    timestamp: new Date().toISOString(),
  }));
});

server.listen(PORT, () => {
  console.log(`🌐 Keep-alive HTTP server listening on port ${PORT}`);
});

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

function formatTokenAge(pairCreatedAt) {
  if (!pairCreatedAt || Number(pairCreatedAt) <= 0) return 'N/A';
  const totalMins = Math.max(0, Math.round((Date.now() - Number(pairCreatedAt)) / 60000));
  if (totalMins >= 1440) {
    const days = Math.floor(totalMins / 1440);
    const hours = Math.floor((totalMins % 1440) / 60);
    return hours > 0 ? `${days}d ${hours}h` : `${days}d`;
  }
  if (totalMins >= 60) {
    const hours = Math.floor(totalMins / 60);
    const mins = totalMins % 60;
    return mins > 0 ? `${hours}h ${mins}m` : `${hours}h`;
  }
  return `${totalMins}m`;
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

// ==================== WSS Real-Time Factory & Swap Monitor (Chainstack + Infura Failover) ====================
function registerDiscoveredPool(token0, token1, poolAddress, isV3, createdAt = Date.now(), isLive = false) {
  if (!isValidEthAddress(token0) || !isValidEthAddress(token1) || !isValidEthAddress(poolAddress)) return;

  const t0 = token0.toLowerCase();
  const t1 = token1.toLowerCase();
  const pool = poolAddress.toLowerCase();

  let targetToken = null;
  let tokenIs0 = true;

  if (QUOTE_TOKENS.has(t0) && !IGNORED_TOKENS.has(t1)) {
    targetToken = t1;
    tokenIs0 = false;
  } else if (QUOTE_TOKENS.has(t1) && !IGNORED_TOKENS.has(t0)) {
    targetToken = t0;
    tokenIs0 = true;
  } else {
    return;
  }

  if (alertedTokens.has(targetToken)) return;

  if (!watchedPools.has(pool)) {
    if (watchedPools.size >= 80) {
      const oldestKey = watchedPools.keys().next().value;
      watchedPools.delete(oldestKey);
    }
    watchedPools.set(pool, { tokenAddr: targetToken, tokenIs0, isV3, createdAt });
    swapFilterDirty = true;
  }

  if (!wssDiscoveredTokens.has(targetToken)) {
    if (wssDiscoveredTokens.size >= 200) {
      const oldestToken = wssDiscoveredTokens.keys().next().value;
      wssDiscoveredTokens.delete(oldestToken);
    }
    wssDiscoveredTokens.set(targetToken, {
      createdAt,
      swapBuys: 0,
      lastSwapAt: 0,
      pairAddress: pool,
    });
    if (isLive) {
      console.log(`⚡ WSS New ${isV3 ? 'V3 Pool' : 'V2 Pair'}: token ${targetToken} | pool ${pool}`);
    }
  }
}

function handleSwapLog(log) {
  try {
    const poolAddr = log.address?.toLowerCase();
    const poolInfo = watchedPools.get(poolAddr);
    if (!poolInfo) return;

    const topic0 = log.topics?.[0]?.toLowerCase();
    let isBuy = false;

    if (topic0 === V2_SWAP_TOPIC.toLowerCase()) {
      const [amount0In, amount1In, amount0Out, amount1Out] = ABI_CODER.decode(
        ['uint256', 'uint256', 'uint256', 'uint256'],
        log.data
      );
      isBuy = poolInfo.tokenIs0
        ? amount0Out > 0n && amount1In > 0n
        : amount1Out > 0n && amount0In > 0n;
    } else if (topic0 === V3_SWAP_TOPIC.toLowerCase()) {
      const [amount0, amount1] = ABI_CODER.decode(
        ['int256', 'int256', 'uint160', 'uint128', 'int24'],
        log.data
      );
      isBuy = poolInfo.tokenIs0
        ? amount0 < 0n && amount1 > 0n
        : amount1 < 0n && amount0 > 0n;
    }

    if (isBuy) {
      const entry = wssDiscoveredTokens.get(poolInfo.tokenAddr);
      if (entry) {
        entry.swapBuys += 1;
        entry.lastSwapAt = Date.now();
      }
    }
  } catch {
    // Ignore non-standard swap payloads
  }
}

function syncSwapSubscription() {
  if (!wsProvider || !swapFilterDirty) return;
  swapFilterDirty = false;

  try {
    if (currentSwapFilter && currentSwapListener) {
      wsProvider.off(currentSwapFilter, currentSwapListener);
    }

    const poolAddresses = Array.from(watchedPools.keys());
    if (poolAddresses.length === 0) {
      currentSwapFilter = null;
      currentSwapListener = null;
      return;
    }

    currentSwapFilter = {
      address: poolAddresses,
      topics: [[V2_SWAP_TOPIC, V3_SWAP_TOPIC]],
    };
    currentSwapListener = handleSwapLog;
    wsProvider.on(currentSwapFilter, currentSwapListener);
  } catch (err) {
    console.warn('⚠️ Failed to sync WSS Swap subscription:', err.message);
  }
}

async function backfillRecentPools() {
  if (!wsProvider || Date.now() - lastBackfillAt < 10 * 60 * 1000) return;
  lastBackfillAt = Date.now();

  try {
    const latestBlock = await wsProvider.getBlockNumber();
    const totalLookback = 1800; // ~6 hours at ~12s/block
    const chunkSize = 500;
    const startBlock = Math.max(0, latestBlock - totalLookback);
    let foundCount = 0;

    for (let fromBlock = startBlock; fromBlock <= latestBlock; fromBlock += chunkSize) {
      const toBlock = Math.min(latestBlock, fromBlock + chunkSize - 1);
      const logs = await wsProvider.getLogs({
        address: [UNISWAP_V2_FACTORY, UNISWAP_V3_FACTORY],
        topics: [[V2_PAIR_CREATED_TOPIC, V3_POOL_CREATED_TOPIC]],
        fromBlock,
        toBlock,
      });

      for (const log of logs) {
        const estimatedCreatedAt = Date.now() - Math.max(0, latestBlock - log.blockNumber) * 12000;
        const addr = log.address.toLowerCase();

        if (addr === UNISWAP_V2_FACTORY.toLowerCase()) {
          const parsed = V2_IFACE.parseLog(log);
          if (parsed) {
            registerDiscoveredPool(parsed.args.token0, parsed.args.token1, parsed.args.pair, false, estimatedCreatedAt, false);
            foundCount++;
          }
        } else if (addr === UNISWAP_V3_FACTORY.toLowerCase()) {
          const parsed = V3_IFACE.parseLog(log);
          if (parsed) {
            registerDiscoveredPool(parsed.args.token0, parsed.args.token1, parsed.args.pool, true, estimatedCreatedAt, false);
            foundCount++;
          }
        }
      }
    }

    syncSwapSubscription();
    console.log(`📜 WSS Backfill complete (${activeWssName}): scanned ~6h (${foundCount} V2/V3 pairs found, ${wssDiscoveredTokens.size} tokens queued).`);
  } catch (err) {
    console.warn('⚠️ WSS backfill warning (continuing with live events):', err.message);
  }
}

function cleanupWssProvider() {
  if (wsHeartbeatTimer) {
    clearInterval(wsHeartbeatTimer);
    wsHeartbeatTimer = null;
  }
  if (swapSyncTimer) {
    clearInterval(swapSyncTimer);
    swapSyncTimer = null;
  }
  if (wsProvider) {
    try {
      wsProvider.removeAllListeners();
      wsProvider.destroy();
    } catch {
      // Ignore cleanup errors
    }
    wsProvider = null;
  }
  activeWssName = null;
  currentSwapFilter = null;
  currentSwapListener = null;
}

function scheduleWssReconnect() {
  if (wsReconnectTimer || WSS_ENDPOINTS.length === 0) return;
  wsReconnectTimer = setTimeout(() => {
    wsReconnectTimer = null;
    wsEndpointIdx = (wsEndpointIdx + 1) % WSS_ENDPOINTS.length;
    connectWss();
  }, 5000);
}

async function connectWss() {
  if (WSS_ENDPOINTS.length === 0) {
    console.warn('⚠️ No WSS URL configured (ETH_WSS_URL / INFURA_WSS_URL) — real-time Uniswap WSS monitoring disabled.');
    return;
  }

  cleanupWssProvider();

  const endpoint = WSS_ENDPOINTS[wsEndpointIdx % WSS_ENDPOINTS.length];
  activeWssName = endpoint.label;

  try {
    console.log(`🔌 Connecting to ${endpoint.label}...`);
    const mainnet = ethers.Network.from(1);
    wsProvider = new ethers.WebSocketProvider(endpoint.url, mainnet, { staticNetwork: mainnet });

    const v2Factory = new ethers.Contract(UNISWAP_V2_FACTORY, V2_IFACE, wsProvider);
    const v3Factory = new ethers.Contract(UNISWAP_V3_FACTORY, V3_IFACE, wsProvider);

    v2Factory.on('PairCreated', (token0, token1, pair) => {
      registerDiscoveredPool(token0, token1, pair, false, Date.now(), true);
    });

    v3Factory.on('PoolCreated', (token0, token1, fee, tickSpacing, pool) => {
      registerDiscoveredPool(token0, token1, pool, true, Date.now(), true);
    });

    wsProvider.on('error', (err) => {
      console.error(`⚠️ ${endpoint.label} Provider error:`, err.message);
    });

    if (wsProvider.websocket) {
      wsProvider.websocket.on('close', () => {
        console.warn(`🔌 ${endpoint.label} closed. Reconnecting in 5s...`);
        cleanupWssProvider();
        scheduleWssReconnect();
      });
      wsProvider.websocket.on('error', (err) => {
        console.error(`⚠️ ${endpoint.label} WebSocket error:`, err.message);
      });
    }

    wsHeartbeatTimer = setInterval(() => {
      if (wsProvider?.websocket && wsProvider.websocket.readyState === 1) {
        try {
          wsProvider.websocket.ping();
        } catch {
          // Ignore ping error
        }
      }
    }, 30000);

    swapSyncTimer = setInterval(syncSwapSubscription, 45000);

    await backfillRecentPools();
    console.log(`✅ ${endpoint.label} connected: monitoring Uniswap V2/V3 Factories & Swap buys in real time.`);
  } catch (err) {
    console.error(`❌ Failed to connect ${endpoint.label}:`, err.message);
    cleanupWssProvider();
    scheduleWssReconnect();
  }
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

// ==================== Dual HTTPS RPC (Chainstack + Infura Round-Robin & Failover) ====================
async function rpcEthCall(to, data) {
  const total = rpcPool.length;
  const startIdx = rpcRoundRobinIdx % total;
  rpcRoundRobinIdx = (rpcRoundRobinIdx + 1) % total;

  let lastErr = null;

  for (let offset = 0; offset < total; offset++) {
    const provider = rpcPool[(startIdx + offset) % total];
    try {
      return await provider.limiter.schedule(async () => {
        const res = await axios.post(
          provider.url,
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
          throw new Error(`${provider.name} RPC Error: ${res.data.error.message}`);
        }
        return res.data?.result;
      });
    } catch (err) {
      lastErr = err;
      console.warn(`⚠️ ${provider.name} call failed (${err.message})${offset + 1 < total ? ' — failing over to next RPC...' : ''}`);
    }
  }

  throw lastErr || new Error('All HTTPS RPC endpoints failed');
}

async function getDevHoldingViaRpc(tokenAddress, creatorAddress) {
  if (!isValidEthAddress(creatorAddress) || BURN_ADDRESSES.has(creatorAddress.toLowerCase())) {
    return null;
  }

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
    label: devBalance === 0n || devPct < 0.01 ? 'Sold ✅' : `${devPct.toFixed(2)}%`,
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

// ==================== Candidate Discovery (No Age/Min-Filter Restrictions) ====================
async function fetchCandidateAddresses() {
  const now = Date.now();

  // Prune WSS entries older than 12 hours or already alerted
  for (const [addr, meta] of wssDiscoveredTokens.entries()) {
    if (now - meta.createdAt > MAX_TOKEN_AGE_MS || alertedTokens.has(addr)) {
      wssDiscoveredTokens.delete(addr);
    }
  }
  for (const [poolAddr, meta] of watchedPools.entries()) {
    if (now - meta.createdAt > MAX_TOKEN_AGE_MS || alertedTokens.has(meta.tokenAddr)) {
      watchedPools.delete(poolAddr);
      swapFilterDirty = true;
    }
  }

  const [boosts, profiles, geckoNew, geckoTrending] = await Promise.all([
    dexGet('https://api.dexscreener.com/token-boosts/latest/v1'),
    dexGet('https://api.dexscreener.com/token-profiles/latest/v1'),
    geckoGet('https://api.geckoterminal.com/api/v2/networks/eth/new_pools'),
    geckoGet('https://api.geckoterminal.com/api/v2/networks/eth/trending_pools'),
  ]);

  const addressSet = new Set();
  const geckoPoolsMap = new Map();

  const addCandidate = (addr) => {
    if (!isValidEthAddress(addr)) return;
    const lower = addr.toLowerCase();
    if (IGNORED_TOKENS.has(lower) || alertedTokens.has(lower)) return;
    addressSet.add(lower);
  };

  // 1. GeckoTerminal trending_pools & new_pools (highest volume/fresh ETH activity)
  if (geckoTrending && Array.isArray(geckoTrending.data)) {
    for (const pool of geckoTrending.data) {
      const baseAddr = extractTokenFromGeckoId(pool.relationships?.base_token?.data?.id);
      const quoteAddr = extractTokenFromGeckoId(pool.relationships?.quote_token?.data?.id);

      if (baseAddr && !IGNORED_TOKENS.has(baseAddr)) {
        addCandidate(baseAddr);
        if (!geckoPoolsMap.has(baseAddr)) geckoPoolsMap.set(baseAddr, pool);
      }
      if (quoteAddr && !IGNORED_TOKENS.has(quoteAddr)) {
        addCandidate(quoteAddr);
        if (!geckoPoolsMap.has(quoteAddr)) geckoPoolsMap.set(quoteAddr, pool);
      }
    }
  }

  if (geckoNew && Array.isArray(geckoNew.data)) {
    for (const pool of geckoNew.data) {
      const baseAddr = extractTokenFromGeckoId(pool.relationships?.base_token?.data?.id);
      const quoteAddr = extractTokenFromGeckoId(pool.relationships?.quote_token?.data?.id);

      if (baseAddr && !IGNORED_TOKENS.has(baseAddr)) {
        addCandidate(baseAddr);
        if (!geckoPoolsMap.has(baseAddr)) geckoPoolsMap.set(baseAddr, pool);
      }
      if (quoteAddr && !IGNORED_TOKENS.has(quoteAddr)) {
        addCandidate(quoteAddr);
        if (!geckoPoolsMap.has(quoteAddr)) geckoPoolsMap.set(quoteAddr, pool);
      }
    }
  }

  // 2. DexScreener boosts & profiles (Ethereum only)
  if (Array.isArray(boosts)) {
    for (const item of boosts) {
      if (item.chainId === 'ethereum') addCandidate(item.tokenAddress);
    }
  }

  if (Array.isArray(profiles)) {
    for (const item of profiles) {
      if (item.chainId === 'ethereum') addCandidate(item.tokenAddress);
    }
  }

  // 3. WSS discovered tokens (all ages, sorted by active Swap buys then newest)
  const wssSorted = Array.from(wssDiscoveredTokens.entries())
    .sort((a, b) => (b[1].swapBuys - a[1].swapBuys) || (b[1].createdAt - a[1].createdAt));

  for (const [addr] of wssSorted) {
    addCandidate(addr);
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

  for (let i = 0; i < candidates.length; i += DEX_CHUNK_SIZE) {
    const chunk = candidates.slice(i, i + DEX_CHUNK_SIZE);
    const raw = await dexGet(`https://api.dexscreener.com/tokens/v1/ethereum/${chunk.join(',')}`);
    const pairs = Array.isArray(raw) ? raw : Array.isArray(raw?.pairs) ? raw.pairs : [];

    recordPairsIntoMap(pairs, candidateSet, bestPairs);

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

// ==================== Basic GoPlus Security + Optional RPC Info ====================
async function checkBasicSecurity(tokenAddress, pairAddress) {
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

  // Reject only honeypots and 100% tax traps
  if (goPlusData.is_honeypot === '1') return null;

  const hasBuyTax = goPlusData.buy_tax !== undefined && goPlusData.buy_tax !== '';
  const hasSellTax = goPlusData.sell_tax !== undefined && goPlusData.sell_tax !== '';
  const buyTaxPct = hasBuyTax ? Number(goPlusData.buy_tax) * 100 : null;
  const sellTaxPct = hasSellTax ? Number(goPlusData.sell_tax) * 100 : null;

  if (buyTaxPct !== null && (Number.isNaN(buyTaxPct) || buyTaxPct >= 100 || buyTaxPct < 0)) return null;
  if (sellTaxPct !== null && (Number.isNaN(sellTaxPct) || sellTaxPct >= 100 || sellTaxPct < 0)) return null;

  // Compute Top 10 & Top 1 for alert display (non-blocking)
  let top1Pct = null;
  let top10Pct = null;

  if (Array.isArray(goPlusData.holders) && goPlusData.holders.length > 0) {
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

    if (filteredHolders.length > 0) {
      filteredHolders.sort((a, b) => Number(b.percent || 0) - Number(a.percent || 0));
      top1Pct = Number(filteredHolders[0].percent || 0) * 100;
      top10Pct = filteredHolders
        .slice(0, 10)
        .reduce((sum, h) => sum + Number(h.percent || 0) * 100, 0);
    }
  }

  // Fetch Dev Holding via Chainstack + Infura RPC for display (non-blocking)
  let devStatus = 'N/A';
  try {
    const devResult = await getDevHoldingViaRpc(lowerToken, goPlusData.creator_address);
    if (devResult) devStatus = devResult.label;
  } catch {
    devStatus = 'N/A';
  }

  return {
    buyTaxPct,
    sellTaxPct,
    top1Pct,
    top10Pct,
    devStatus,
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
  const ageStr = formatTokenAge(pair.pairCreatedAt);
  const buys = Number(pair.txns?.h1?.buys || 0);
  const sells = Number(pair.txns?.h1?.sells || 0);

  const buyTaxStr = security.buyTaxPct !== null ? `${security.buyTaxPct.toFixed(1)}%` : 'N/A';
  const sellTaxStr = security.sellTaxPct !== null ? `${security.sellTaxPct.toFixed(1)}%` : 'N/A';
  const top10Str = security.top10Pct !== null ? `${security.top10Pct.toFixed(1)}%` : 'N/A';
  const top1Str = security.top1Pct !== null ? `${security.top1Pct.toFixed(2)}%` : 'N/A';

  const uniswapUrl = `https://app.uniswap.org/swap?outputCurrency=${tokenAddress}&chain=ethereum`;
  const dexScreenerUrl = `https://dexscreener.com/ethereum/${tokenAddress}`;
  const dexToolsUrl = `https://www.dextools.io/app/en/ether/pair-explorer/${pair.pairAddress}`;
  const etherscanUrl = `https://etherscan.io/token/${tokenAddress}`;

  return [
    `🔵🚨 <b>ETH ALPHA ALERT!</b> 🚨🔵`,
    ``,
    `🪙 <b>Token:</b> ${name} (<b>$${symbol}</b>)`,
    `💰 <b>MC:</b> ${formatUsd(mc)}  |  ⏱ <b>Age:</b> ${ageStr}`,
    `💧 <b>LP:</b> ${formatUsd(lp)}  |  📊 <b>Vol 1h:</b> ${formatUsd(vol1h)}`,
    `🟢 <b>Buys/Sells (1h):</b> ${buys} / ${sells}`,
    `🛡 <b>Buy/Sell Tax:</b> ${buyTaxStr} / ${sellTaxStr}`,
    `🐋 <b>Top 10:</b> ${top10Str}  |  <b>Top 1:</b> ${top1Str}`,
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

  console.log('😴 Alert sent! Entering 15-minute full scan sleep to conserve RPC & prevent spam...');
  sleepTimeout = setTimeout(() => {
    isSleeping = false;
    console.log('⏰ 15-minute sleep ended. Resuming ETH Alpha Alert scanning...');
  }, SLEEP_DURATION_MS);
}

// ==================== Main Scanner Loop (Top 1 Pick by Vol 1h -> Liquidity) ====================
async function runScanner() {
  if (isSleeping || isScanning) return;
  isScanning = true;

  try {
    console.log('🔍 Scanning Ethereum Mainnet (WSS + DexScreener + GeckoTerminal)...');
    const { candidates, geckoPoolsMap } = await fetchCandidateAddresses();
    if (candidates.length === 0) {
      console.log('ℹ️ No new Ethereum candidates found.');
      return;
    }

    const bestPairs = await fetchBestDexPairs(candidates, geckoPoolsMap);

    // Exclude already alerted tokens and rank by highest 1h volume, then highest liquidity
    const rankedPairs = Array.from(bestPairs.entries())
      .filter(([addr]) => !alertedTokens.has(addr))
      .map(([, pair]) => pair)
      .sort((a, b) => {
        const volDiff = Number(b.volume?.h1 || 0) - Number(a.volume?.h1 || 0);
        if (volDiff !== 0) return volDiff;
        return Number(b.liquidity?.usd || 0) - Number(a.liquidity?.usd || 0);
      });

    console.log(`📊 Ranked ${rankedPairs.length} candidate(s) by 1h Volume & Liquidity.`);

    if (rankedPairs.length === 0) return;

    // Inspect #1 pick first; if honeypot or 100% tax, automatically fall through to #2, #3, etc.
    for (let idx = 0; idx < rankedPairs.length; idx++) {
      const pair = rankedPairs[idx];
      const target = pair._targetToken || pair.baseToken;
      const tokenAddr = target.address;
      const lowerAddr = tokenAddr.toLowerCase();

      if (alertedTokens.has(lowerAddr)) continue;

      try {
        console.log(`🔎 Checking #${idx + 1} pick: $${target.symbol} | Vol 1h: ${formatUsd(pair.volume?.h1)} | LP: ${formatUsd(pair.liquidity?.usd)}`);
        const security = await checkBasicSecurity(tokenAddr, pair.pairAddress);

        if (!security) {
          console.log(`🚫 Honeypot / 100% Tax rejected (#${idx + 1}): $${target.symbol} (${tokenAddr}) — moving to next...`);
          continue;
        }

        const message = buildAlertMessage(pair, security);
        const sentMsg = await sendTelegramMessage(message);

        if (sentMsg) {
          const entryMc = Number(pair.marketCap || pair.fdv || 0);
          alertedTokens.add(lowerAddr);
          wssDiscoveredTokens.delete(lowerAddr);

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

          console.log(`🚀 ETH ALPHA ALERT SENT (#${idx + 1} Pick): $${target.symbol} (${tokenAddr})`);
          activateSleepMode();
          break; // Send only the Top 1 valid pick, then sleep 15 minutes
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

    for (const [addr, info] of trackedTokens.entries()) {
      if (now - info.alertedAt > MAX_TRACKED_AGE_MS) {
        trackedTokens.delete(addr);
      }
    }

    if (trackedTokens.size === 0) return;

    const allAddresses = Array.from(trackedTokens.keys());
    const trackedSet = new Set(allAddresses);
    const bestPairs = new Map();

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

      let highestReached = null;
      for (const m of MILESTONES) {
        if (m > info.lastMilestone && multiplier >= m) {
          highestReached = m;
        }
      }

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
(async () => {
  console.log(`🔵 ETH Alpha Alert initialized with HTTPS RPCs: [${rpcPool.map((p) => p.name).join(', ')}]`);
  await connectWss();

  runScanner();
  setInterval(runScanner, SCAN_INTERVAL_MS);

  // Offset multiplier tracker by 42s so it never collides with the scanner
  setTimeout(() => {
    runMultiplierTracker();
    setInterval(runMultiplierTracker, TRACKER_INTERVAL_MS);
  }, 42 * 1000);
})();
