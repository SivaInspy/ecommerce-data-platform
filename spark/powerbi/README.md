# Power BI Dashboard

## Real-Time E-Commerce Data Platform

This directory contains the Power BI reporting documentation, report, and dashboard assets for the Real-Time E-Commerce Data Platform.

## Reporting Assets

- `ecommerce-data-platform.pbix`: Power BI report.
- `Dashboard.png`: Dashboard preview.

## Data Source

Power BI consumes reporting-ready CSV datasets exported from the validated Spark Gold layer, rather than raw or intermediate data.

| Analytical dataset | BI export file |
| --- | --- |
| Overall Metrics | `overall_metrics.csv` |
| Revenue by Category | `revenue_by_category.csv` |
| Revenue by City | `revenue_by_city.csv` |
| Sales Trend | `sales_trend.csv` |

The exported files are located in `spark/bi_export/`.

## Architecture and Data Flow

Kafka → Spark Structured Streaming → Bronze → Silver → Gold → BI Export (CSV) → Power BI

## Dashboard

The report presents:

- Total Orders
- Total Revenue
- Average Order Value
- Revenue by Category
- Revenue by City
- Daily Sales Trend

## Regenerate Reporting Datasets

After refreshing the Spark Gold output, regenerate the CSV exports from the `spark/` directory:

```powershell
cd spark
python export_gold_to_csv.py
```

This produces the following files in `spark/bi_export/`:

- `overall_metrics.csv`
- `revenue_by_category.csv`
- `revenue_by_city.csv`
- `sales_trend.csv`

Refresh the Power BI report after regenerating these exports. If the `.pbix` data source refers to a path on another machine, update the data source settings to point to the local CSV files before refreshing.

**Do not edit the reporting CSVs manually.** They are interchange files derived from Gold Parquet and should be rebuilt from the current Gold output.

## Documentation

See the repository root README for the complete pipeline architecture and BI export notes. Power BI assets are maintained in the repository-level `powerbi/` directory. See also [`../../powerbi/README.md`](../../powerbi/README.md) where that relative path applies.
