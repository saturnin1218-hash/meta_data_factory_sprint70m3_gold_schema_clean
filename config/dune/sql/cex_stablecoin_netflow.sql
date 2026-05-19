-- Stablecoin netflow vers CEX: inflow CEX - outflow CEX.
-- IMPORTANT: renseigner/industrialiser cex_addresses via labels Dune ou une table interne versionnée.
WITH stablecoins(symbol, contract_address) AS (
    VALUES
        ('USDT', 0xdAC17F958D2ee523a2206206994597C13D831ec7),
        ('USDC', 0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48),
        ('DAI',  0x6B175474E89094C44Da98b954EedeAC495271d0F)
), cex_addresses(address) AS (
    VALUES
        -- TODO: ajouter ici les wallets CEX validés ou remplacer par une table de labels Dune fiable.
        (0x0000000000000000000000000000000000000001)
), transfers AS (
    SELECT
        date_trunc('{{granularity}}', t.block_time) AS timestamp,
        'ethereum' AS chain,
        CASE
            WHEN t."to" IN (SELECT address FROM cex_addresses) THEN coalesce(t.amount_usd, 0)
            WHEN t."from" IN (SELECT address FROM cex_addresses) THEN -coalesce(t.amount_usd, 0)
            ELSE 0
        END AS signed_value_usd
    FROM tokens.transfers t
    JOIN stablecoins s
      ON t.blockchain = 'ethereum'
     AND t.contract_address = s.contract_address
    WHERE t.block_time >= TIMESTAMP '{{start_date}}'
      AND t.block_time < TIMESTAMP '{{end_date}}'
      AND (t."to" IN (SELECT address FROM cex_addresses) OR t."from" IN (SELECT address FROM cex_addresses))
)
SELECT
    timestamp,
    'cex_stablecoin_netflow' AS metric_name,
    chain,
    'STABLECOINS' AS asset,
    sum(signed_value_usd) AS value,
    'USD' AS unit,
    '{{output_granularity}}' AS granularity
FROM transfers
GROUP BY 1, 3
ORDER BY 1;
