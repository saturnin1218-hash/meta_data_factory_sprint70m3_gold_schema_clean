-- ETH CEX netflow via traces/transfers natifs Ethereum.
-- IMPORTANT: remplacer cex_addresses par un référentiel de labels CEX validé.
WITH cex_addresses(address) AS (
    VALUES
        (0x0000000000000000000000000000000000000001)
), eth_transfers AS (
    SELECT
        date_trunc('{{granularity}}', block_time) AS timestamp,
        CASE
            WHEN "to" IN (SELECT address FROM cex_addresses) THEN value / 1e18
            WHEN "from" IN (SELECT address FROM cex_addresses) THEN -value / 1e18
            ELSE 0
        END AS signed_value_eth
    FROM ethereum.traces
    WHERE block_time >= TIMESTAMP '{{start_date}}'
      AND block_time < TIMESTAMP '{{end_date}}'
      AND success = true
      AND value > 0
      AND ("to" IN (SELECT address FROM cex_addresses) OR "from" IN (SELECT address FROM cex_addresses))
)
SELECT
    timestamp,
    'eth_cex_netflow' AS metric_name,
    'ethereum' AS chain,
    'ETH' AS asset,
    sum(signed_value_eth) AS value,
    'ETH' AS unit,
    '{{output_granularity}}' AS granularity
FROM eth_transfers
GROUP BY 1
ORDER BY 1;
