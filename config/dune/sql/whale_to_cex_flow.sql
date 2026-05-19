-- Whale -> CEX flow USD, template Ethereum/stablecoins V1.
-- Seuil V1: transferts >= 1M USD vers CEX. Ajuster cex_addresses et tokens selon périmètre.
WITH cex_addresses(address) AS (
    VALUES
        (0x0000000000000000000000000000000000000001)
), whale_transfers AS (
    SELECT
        date_trunc('{{granularity}}', t.block_time) AS timestamp,
        'ethereum' AS chain,
        coalesce(t.symbol, 'UNKNOWN') AS asset,
        coalesce(t.amount_usd, 0) AS value_usd
    FROM tokens.transfers t
    WHERE t.blockchain = 'ethereum'
      AND t.block_time >= TIMESTAMP '{{start_date}}'
      AND t.block_time < TIMESTAMP '{{end_date}}'
      AND t."to" IN (SELECT address FROM cex_addresses)
      AND coalesce(t.amount_usd, 0) >= 1000000
)
SELECT
    timestamp,
    'whale_to_cex_flow' AS metric_name,
    chain,
    'ALL' AS asset,
    sum(value_usd) AS value,
    'USD' AS unit,
    '{{output_granularity}}' AS granularity
FROM whale_transfers
GROUP BY 1, 3
ORDER BY 1;
