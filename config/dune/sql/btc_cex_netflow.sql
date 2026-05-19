-- BTC CEX netflow: template institutionnel.
-- À brancher sur la table Bitcoin native disponible dans ton plan Dune ou sur une table curated/labels.
-- Le SELECT ci-dessous fournit le schéma cible et retourne 0 ligne tant que la source BTC n'est pas renseignée.
SELECT
    cast(NULL AS timestamp) AS timestamp,
    'btc_cex_netflow' AS metric_name,
    'bitcoin' AS chain,
    'BTC' AS asset,
    cast(NULL AS double) AS value,
    'BTC' AS unit,
    '{{output_granularity}}' AS granularity
WHERE false;
