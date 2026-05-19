# Parser fix Binance Vision klines

- lecture robuste des CSV klines-like avec ou sans en-tête
- normalisation des alias Binance Vision (`count`, `taker_buy_volume`, `taker_buy_quote_volume`)
- parsing explicite des timestamps `open_time` et `close_time` en millisecondes
- ajout de tests de non-régression sur fichiers klines headered et headerless
