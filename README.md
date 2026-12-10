# lakehouse_cambio
Pipeline medalhão no Databricks Free Edition com cotações PTAX do Banco Central (USD, EUR, GBP): API → bronze (Auto Loader) → silver (MERGE idempotente + data quality) → gold. Job em Asset Bundle.
