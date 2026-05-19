# Sprint 56.6 — All-in-one path fix

Correctif ciblé de l'orchestrateur multi-source :

- `YFinanceSilverIntegrator` accepte maintenant comme Silver d'entrée :
  - `silver_merged_SYMBOL_INTERVAL_YYYY-MM.parquet`
  - `silver_defillama_merged_SYMBOL_INTERVAL_YYYY-MM.parquet`
- Cela permet au mode `binance-macro-defillama-yfinance-e2e` d'enrichir correctement le Silver intermédiaire DefiLlama.
- Aucun changement de contrat sur les commandes existantes.

Commande de validation :

```powershell
pytest -q
```

Puis relancer l'E2E all-in-one.
