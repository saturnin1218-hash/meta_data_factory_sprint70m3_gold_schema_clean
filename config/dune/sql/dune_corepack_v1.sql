-- Sprint60 Dune Core Pack V1 cost-optimized query.
-- Goal: return the 5 Dune Core Pack metrics in a single execution to reduce credits.
-- Default granularity should be day (1d). Hour remains possible for short debug windows.
-- Required output schema: timestamp, metric_name, chain, asset, value, unit, granularity.

WITH stablecoins(symbol, contract_address) AS (
    VALUES
        ('USDT', 0xdAC17F958D2ee523a2206206994597C13D831ec7),
        ('USDC', 0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48),
        ('DAI',  0x6B175474E89094C44Da98b954EedeAC495271d0F)
),
cex_addresses(address) AS (
    VALUES
        -- TODO production: replace by a versioned/curated CEX address table or Dune labels query.
        (0x0000000000000000000000000000000000000001)
),
stablecoin_transfers AS (
    SELECT
        date_trunc('{{granularity}}', t.block_time) AS timestamp,
        'ethereum' AS chain,
        s.symbol AS asset,
        lower(cast(t."from" AS varchar)) AS from_addr,
        lower(cast(t."to" AS varchar)) AS to_addr,
        t."from" AS from_raw,
        t."to" AS to_raw,
        coalesce(t.amount_usd, 0) AS amount_usd
    FROM tokens.transfers t
    JOIN stablecoins s
      ON t.blockchain = 'ethereum'
     AND t.contract_address = s.contract_address
    WHERE t.block_time >= TIMESTAMP '{{start_date}}'
      AND t.block_time < TIMESTAMP '{{end_date}}'
),
stablecoin_net_issuance AS (
    SELECT
        timestamp,
        'stablecoin_net_issuance' AS metric_name,
        chain,
        'STABLECOINS' AS asset,
        sum(
            CASE
                WHEN from_addr = '0x0000000000000000000000000000000000000000' THEN amount_usd
                WHEN to_addr = '0x0000000000000000000000000000000000000000' THEN -amount_usd
                ELSE 0
            END
        ) AS value,
        'USD' AS unit,
        '{{output_granularity}}' AS granularity
    FROM stablecoin_transfers
    GROUP BY 1, 3
),
cex_stablecoin_netflow AS (
    SELECT
        timestamp,
        'cex_stablecoin_netflow' AS metric_name,
        chain,
        'STABLECOINS' AS asset,
        sum(
            CASE
                WHEN to_raw IN (SELECT address FROM cex_addresses) THEN amount_usd
                WHEN from_raw IN (SELECT address FROM cex_addresses) THEN -amount_usd
                ELSE 0
            END
        ) AS value,
        'USD' AS unit,
        '{{output_granularity}}' AS granularity
    FROM stablecoin_transfers
    WHERE to_raw IN (SELECT address FROM cex_addresses)
       OR from_raw IN (SELECT address FROM cex_addresses)
    GROUP BY 1, 3
),
eth_cex_netflow AS (
    SELECT
        date_trunc('{{granularity}}', block_time) AS timestamp,
        'eth_cex_netflow' AS metric_name,
        'ethereum' AS chain,
        'ETH' AS asset,
        sum(
            CASE
                WHEN "to" IN (SELECT address FROM cex_addresses) THEN value / 1e18
                WHEN "from" IN (SELECT address FROM cex_addresses) THEN -value / 1e18
                ELSE 0
            END
        ) AS value,
        'ETH' AS unit,
        '{{output_granularity}}' AS granularity
    FROM ethereum.traces
    WHERE block_time >= TIMESTAMP '{{start_date}}'
      AND block_time < TIMESTAMP '{{end_date}}'
      AND success = true
      AND value > 0
      AND ("to" IN (SELECT address FROM cex_addresses) OR "from" IN (SELECT address FROM cex_addresses))
    GROUP BY 1
),
whale_to_cex_flow AS (
    SELECT
        timestamp,
        'whale_to_cex_flow' AS metric_name,
        chain,
        'ALL' AS asset,
        sum(amount_usd) AS value,
        'USD' AS unit,
        '{{output_granularity}}' AS granularity
    FROM stablecoin_transfers
    WHERE to_raw IN (SELECT address FROM cex_addresses)
      AND amount_usd >= 1000000
    GROUP BY 1, 3
),
btc_cex_netflow AS (
    -- Placeholder: Dune does not expose the same BTC table set on every plan/workspace.
    -- Replace this block with your curated Bitcoin CEX labels/table when available.
    SELECT
        cast(NULL AS timestamp) AS timestamp,
        'btc_cex_netflow' AS metric_name,
        'bitcoin' AS chain,
        'BTC' AS asset,
        cast(NULL AS double) AS value,
        'BTC' AS unit,
        '{{output_granularity}}' AS granularity
    WHERE false
)
SELECT * FROM stablecoin_net_issuance
UNION ALL SELECT * FROM cex_stablecoin_netflow
UNION ALL SELECT * FROM btc_cex_netflow
UNION ALL SELECT * FROM eth_cex_netflow
UNION ALL SELECT * FROM whale_to_cex_flow
ORDER BY 1, 2, 3, 4;
