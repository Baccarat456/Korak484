// Crypto "Whale" NFT Tracker Scraper
// Primary mode: use Alchemy's alchemy_getAssetTransfers JSON-RPC method to fetch NFT transfers for provided addresses.
// - For each start address we query transfers both where address is sender and receiver.
// - We apply simple filters: includeCollections (if provided), min quantity, and optional OpenSea enrichment.
// Notes:
// - Alchemy API key is strongly recommended. Without it the Actor will exit with a helpful message.
// - Estimating USD/ETH price of NFT transfers reliably requires marketplace event data (OpenSea/Seaport/LooksRare). We attempt optional enrichment when an OpenSea key is provided.
// - This is a starter: tune pagination, rate limits, and error handling before production use.

import { Actor } from 'apify';
import { Dataset } from 'crawlee';

await Actor.init();

const input = (await Actor.getInput()) ?? {};
const {
  startAddresses = [],
  includeCollections = [],
  minTokenQuantity = 1,
  alchemyApiKey = '',
  network = 'eth-mainnet',
  maxRequestsPerCrawl = 200,
  maxTransfersPerAddress = 200,
  enrichWithOpenSea = false,
  openSeaApiKey = ''
} = input;

// Basic validation
if (!Array.isArray(startAddresses) || startAddresses.length === 0) {
  Actor.log.fatal('Please provide at least one wallet address in startAddresses');
  await Actor.exit({ exitCode: 1 });
}
if (!alchemyApiKey) {
  Actor.log.fatal('Alchemy API key is required for reliable NFT transfer data. Set alchemyApiKey in the input.');
  await Actor.exit({ exitCode: 1 });
}

// Map network to Alchemy base URL
const ALCHEMY_BASE_FOR_NETWORK = {
  'eth-mainnet': `https://eth-mainnet.g.alchemy.com/v2/${alchemyApiKey}`,
  'polygon-mainnet': `https://polygon-mainnet.g.alchemy.com/v2/${alchemyApiKey}`,
  'optimism-mainnet': `https://opt-mainnet.g.alchemy.com/v2/${alchemyApiKey}`,
  'arbitrum-mainnet': `https://arb-mainnet.g.alchemy.com/v2/${alchemyApiKey}`
};

const baseUrl = ALCHEMY_BASE_FOR_NETWORK[network];
if (!baseUrl) {
  Actor.log.fatal('Unsupported network selected. Supported: eth-mainnet, polygon-mainnet, optimism-mainnet, arbitrum-mainnet');
  await Actor.exit({ exitCode: 1 });
}

// Helper: call Alchemy JSON-RPC alchemy_getAssetTransfers
async function alchemyGetAssetTransfers(params) {
  const body = {
    jsonrpc: '2.0',
    id: 1,
    method: 'alchemy_getAssetTransfers',
    params: [params]
  };
  const res = await fetch(baseUrl, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body)
  });
  if (!res.ok) {
    const txt = await res.text().catch(() => '');
    throw new Error(`Alchemy HTTP ${res.status}: ${txt}`);
  }
  const j = await res.json();
  if (j.error) throw new Error(`Alchemy error: ${JSON.stringify(j.error)}`);
  return j.result;
}

// Optional: enrich token with OpenSea last sale (best-effort)
async function enrichWithOpenSeaIfPossible(contract, tokenId) {
  if (!enrichWithOpenSea) return null;
  // OpenSea API: GET /api/v1/asset/{asset_contract_address}/{token_id}/
  // Note: this endpoint may be rate-limited and may require an API key via X-API-KEY
  try {
    const url = `https://api.opensea.io/api/v1/asset/${contract}/${tokenId}/`;
    const headers = {};
    if (openSeaApiKey) headers['X-API-KEY'] = openSeaApiKey;
    const res = await fetch(url, { headers });
    if (!res.ok) {
      const txt = await res.text().catch(() => '');
      Actor.log.debug('OpenSea enrichment failed', { contract, tokenId, status: res.status, body: txt.slice(0, 200) });
      return null;
    }
    const json = await res.json();
    const lastSale = json.last_sale || null;
    let estimatedPriceEth = null;
    if (lastSale && lastSale.total_price && lastSale.payment_token && lastSale.payment_token.eth_price) {
      // last_sale.total_price is in token decimals; payment_token.decimals exists but OpenSea returns eth_price (approx)
      estimatedPriceEth = parseFloat(lastSale.total_price) / Math.pow(10, lastSale.payment_token.decimals || 18);
      // If eth_price is provided, use it as sanity check. Here we just return estimatedPriceEth.
    }
    const collectionSlug = json.collection && json.collection.slug ? json.collection.slug : null;
    return { estimatedPriceEth, collectionSlug, raw: json };
  } catch (err) {
    Actor.log.debug('OpenSea enrichment exception', { error: err.message, contract, tokenId });
    return null;
  }
}

// Utility convert hex block number to int and to ISO via block timestamp fetch (Alchemy)
async function getBlockTimestamp(blockNumHex) {
  try {
    // If blockNumHex starts with '0x', Alchemy accepts eth_getBlockByNumber
    const body = {
      jsonrpc: '2.0',
      id: 1,
      method: 'eth_getBlockByNumber',
      params: [blockNumHex, false]
    };
    const res = await fetch(baseUrl, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body)
    });
    if (!res.ok) return null;
    const j = await res.json();
    if (j.result && j.result.timestamp) {
      // timestamp is hex
      const ts = parseInt(j.result.timestamp, 16);
      return new Date(ts * 1000).toISOString();
    }
    return null;
  } catch (err) {
    Actor.log.debug('Block timestamp fetch error', { error: err.message });
    return null;
  }
}

const datasetPush = async (item) => {
  try {
    await Dataset.pushData(item);
  } catch (err) {
    Actor.log.error('Failed to push data to Dataset', { error: err.message });
  }
};

const nowISO = () => new Date().toISOString();

for (const addressRaw of startAddresses) {
  const address = (addressRaw || '').trim();
  if (!address) continue;

  Actor.log.info('Processing address', { address });

  // We'll fetch transfers where address is either fromAddress or toAddress.
  // Alchemy supports pagination via pageKey. We'll loop until we collect up to maxTransfersPerAddress.
  let collected = 0;

  // Helper to fetch transfers using given params and process them
  const processTransfersForParams = async (baseParams) => {
    let pageKey = undefined;
    let attempts = 0;
    while (collected < maxTransfersPerAddress) {
      const params = Object.assign({}, baseParams, {
        maxCount: '0x' + Math.min(100, maxTransfersPerAddress - collected).toString(16)
      });
      if (pageKey) params.pageKey = pageKey;

      let result;
      try {
        result = await alchemyGetAssetTransfers(params);
      } catch (err) {
        Actor.log.error('Alchemy getAssetTransfers failed', { error: err.message, params });
        attempts += 1;
        if (attempts > 3) break;
        await new Promise((r) => setTimeout(r, 1000 * attempts));
        continue;
      }

      const transfers = result.transfers || [];
      pageKey = result.pageKey;

      for (const t of transfers) {
        if (collected >= maxTransfersPerAddress) break;
        try {
          // Alchemy transfer fields include: category, from, to, asset, erc1155Metadata, value, rawContract, tokenId, etc.
          const category = t.category || null; // 'erc721' | 'erc1155' | 'external' etc.
          // Determine contract address and tokenId (ERC-721/1155)
          let contract = null;
          let tokenId = null;
          let quantity = null;

          if (t.erc721TokenId) {
            contract = t.rawContract && t.rawContract.address ? t.rawContract.address.toLowerCase() : (t.contract && t.contract.address ? t.contract.address.toLowerCase() : null);
            tokenId = t.erc721TokenId || t.tokenId || null;
            quantity = 1;
          } else if (t.erc1155Metadata && t.erc1155Metadata.length) {
            // ERC1155: metadata array with tokenId and value
            const meta = t.erc1155Metadata[0];
            contract = t.rawContract && t.rawContract.address ? t.rawContract.address.toLowerCase() : (t.contract && t.contract.address ? t.contract.address.toLowerCase() : null);
            tokenId = meta.tokenId || null;
            quantity = meta.value ? parseInt(meta.value, 10) : null;
          } else {
            // fallback
            contract = t.rawContract && t.rawContract.address ? t.rawContract.address.toLowerCase() : (t.contract && t.contract.address ? t.contract.address.toLowerCase() : null);
            tokenId = t.tokenId || null;
          }

          // Skip if quantity below threshold
          if ((quantity || 1) < minTokenQuantity) {
            continue;
          }

          // If includeCollections specified, filter by contract or slug (we only can compare contract address)
          if (Array.isArray(includeCollections) && includeCollections.length > 0) {
            const normalizedIncludes = includeCollections.map((c) => (c || '').toLowerCase());
            if (!contract || !normalizedIncludes.includes(contract) && !normalizedIncludes.includes((t.contract && t.contract.address ? t.contract.address.toLowerCase() : ''))) {
              // skip
              continue;
            }
          }

          // Attempt to resolve timestamp
          let timestampISO = null;
          if (t.blockNum) {
            timestampISO = await getBlockTimestamp(t.blockNum).catch(() => null);
          } else if (t.metadata && t.metadata.blockTimestamp) {
            timestampISO = new Date(t.metadata.blockTimestamp * 1000).toISOString();
          }

          // Attempt marketplace detection: check if to or from address matches known marketplace contracts (simple heuristics)
          const marketplace = (() => {
            const m = (t.to || '').toLowerCase();
            const marketplaces = {
              openseaSeaport: ['0x00000000006c3852cbef3e08e8df289169ede581'.toLowerCase()], // example seaport contract
              looksrare: ['0x59728544b08ab483533076417fbbb2fd0b17ce3a'.toLowerCase()]
            };
            for (const k of Object.keys(marketplaces)) {
              if (marketplaces[k].includes(m)) return k;
            }
            return null;
          })();

          // Optionally enrich with OpenSea to get last sale estimate
          let enriched = null;
          if (enrichWithOpenSea && contract && tokenId) {
            enriched = await enrichWithOpenSeaIfPossible(contract, tokenId);
          }

          const item = {
            chain: network,
            txHash: t.hash || t.transactionHash || null,
            blockNumber: t.blockNum || null,
            timestamp: timestampISO,
            contract: contract,
            tokenId: tokenId,
            category: category,
            from: t.from || null,
            to: t.to || null,
            quantity: quantity || null,
            collectionSlugOrName: enriched && enriched.collectionSlug ? enriched.collectionSlug : null,
            estimatedPriceEth: enriched && enriched.estimatedPriceEth ? enriched.estimatedPriceEth : null,
            marketplace: marketplace,
            metadata: t,
            note: 'fetched via alchemy_getAssetTransfers',
            scrapedAt: nowISO()
          };

          await datasetPush(item);
          collected += 1;
        } catch (err) {
          Actor.log.error('Failed to process transfer item', { error: err.message });
        }
      }

      // If no pageKey or no transfers, break
      if (!pageKey || (transfers.length === 0)) break;
      // small delay to avoid rate-limit bursts
      await new Promise((r) => setTimeout(r, 200));
    }
  };

  // Fetch transfers where address is receiver (toAddress)
  try {
    Actor.log.info('Fetching transfers where address is recipient', { address });
    await processTransfersForParams({
      fromBlock: '0x0',
      toBlock: 'latest',
      toAddress: address,
      category: ['erc721', 'erc1155']
    });
  } catch (err) {
    Actor.log.error('Error fetching incoming transfers', { address, error: err.message });
  }

  // Fetch transfers where address is sender (fromAddress)
  try {
    Actor.log.info('Fetching transfers where address is sender', { address });
    await processTransfersForParams({
      fromBlock: '0x0',
      toBlock: 'latest',
      fromAddress: address,
      category: ['erc721', 'erc1155']
    });
  } catch (err) {
    Actor.log.error('Error fetching outgoing transfers', { address, error: err.message });
  }

  Actor.log.info('Finished address', { address, collected });
}

// Finalize
await Actor.exit();
