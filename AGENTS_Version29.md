# What are Apify Actors?

- Actors are serverless programs packaged as Docker images. They accept defined JSON input, run a job, and produce structured output.

## This Actor: Crypto "Whale" NFT Tracker Scraper

Purpose
- Track NFT transfers (ERC-721, ERC-1155) involving specific wallet addresses ("whales") and save structured transfer records for monitoring and analysis.

How it works (starter)
- Primary data source: Alchemy JSON-RPC method `alchemy_getAssetTransfers` (reliable and recommended).
- For each address in the input `startAddresses` the Actor queries incoming and outgoing NFT transfers, paginates, filters by collection (optional), and records transfers to the Dataset.
- Optional enrichment: calls OpenSea asset endpoint (rate-limited) to fetch last sale / metadata for a token when requested.

Why Alchemy?
- Alchemy provides normalized transfer events (ERC-721 / ERC-1155) and pagination that avoids fragile HTML scraping. It is strongly recommended to supply `alchemyApiKey` in the Actor input.

Limitations & notes
- NFT sale price is not always present in a transfer event. Marketplace sale price often requires querying marketplace-specific event APIs (OpenSea, Seaport, LooksRare) or decoding on-chain marketplace events.
- OpenSea enrichment is optional and may be rate-limited; an API key increases quota.
- This is a starter. For production:
  - Add robust retry/backoff, concurrency limits, and request pacing.
  - Add KV-store time-series storage for change detection and historical tracking.
  - Add webhook/alerting for threshold triggers (big transfers, new collections).
  - Consider direct marketplace indexing (via subgraphs, marketplace APIs) to reliably capture sale amounts.
  - Use authenticated provider APIs and respect rate limits and terms.

Commands (run from project root: crypto-whale-nft-tracker-scraper)
1. Create directory & save files (do NOT create storage/)
   - mkdir crypto-whale-nft-tracker-scraper
   - cd crypto-whale-nft-tracker-scraper
   - (create the files above in that folder)

2. Install dependencies:
   - npm install

3. Run locally:
   - node src/main.js
   - or, using Apify CLI:
     - apify run

4. Push to Apify platform:
   - apify login
   - apify push

Input example (JSON)
```json
{
  "startAddresses": ["0xYourWatchedAddress1", "0xYourWatchedAddress2"],
  "alchemyApiKey": "your-alchemy-key",
  "network": "eth-mainnet",
  "includeCollections": ["0x06012c8cf97BEaD5deAe237070F9587f8E7A266d"], 
  "minTokenQuantity": 1,
  "maxTransfersPerAddress": 200,
  "enrichWithOpenSea": false
}
```

Security & legal
- Do not use scraped data to bypass platform rules or privacy constraints.
- Respect API terms (Alchemy, OpenSea) and on-chain data usage policies.
- When contacting third-party APIs, store keys securely (do not commit to source).

Want next?
- (A) Add KV-store time-series historical tracking and threshold-based webhook alerts (Slack/Discord/HTTP).
- (B) Add marketplace event decoding to estimate sale prices from Seaport / LooksRare logs (requires on-chain log decoding and potentially indexing).
- (C) Convert to a streaming mode that listens to Alchemy webhooks or web3 websocket logs for near-realtime alerts.

Which enhancement would you like next? (A/B/C)