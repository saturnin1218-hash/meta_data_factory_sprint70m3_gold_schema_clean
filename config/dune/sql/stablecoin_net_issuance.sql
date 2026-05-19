-- Sprint59.1 Dune Core Pack V1
-- Objectif: stablecoin mint - burn agrégé en 1h.
-- Tokens initiaux: USDT, USDC, DAI sur Ethereum. À étendre ensuite à Tron/Arbitrum/Base/Solana selon tables disponibles.
-- Sortie obligatoire: timestamp, metric_name, chain, asset, value, unit, granularity.
WITH stablecoins(symbol, contract_address) AS (
    VALUES
        ('USDT', 0xdAC17F958D2ee523a2206206994597C13D831ec7),
        ('USDC', 0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48),
        ('DAI',  0x6B175474E89094C44Da98b954EedeAC495271d0F)
), transfers AS (
    SELECT
        date_trunc('{{granularity}}', t.block_time) AS timestamp,
        'ethereum' AS chain,
        s.symbol AS asset,
        CASE
            WHEN lower(cast(t."from" AS varchar)) = '0x0000000000000000000000000000000000000000' THEN coalesce(t.amount_usd, 0)
            WHEN lower(cast(t."to" AS varchar)) = '0x0000000000000000000000000000000000000000' THEN -coalesce(t.amount_usd, 0)
            ELSE 0
        END AS signed_value_usd
    FROM tokens.transfers t
    JOIN stablecoins s
      ON t.blockchain = 'ethereum'
     AND t.contract_address = s.contract_address
    WHERE t.block_time >= TIMESTAMP '{{start_date}}'
      AND t.block_time < TIMESTAMP '{{end_date}}'
)
SELECT
    timestamp,
    'stablecoin_net_issuance' AS metric_name,
    chain,
    'STABLECOINS' AS asset,
    sum(signed_value_usd) AS value,
    'USD' AS unit,
    '{{output_granularity}}' AS granularity
FROM transfers
GROUP BY 1, 3
ORDER BY 1;
