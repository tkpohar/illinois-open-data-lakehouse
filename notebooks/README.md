# Notebooks

Generated Jupyter notebooks over the gold layer. Don't edit them by hand: each one is
generated from a definition in `src/lakehouse/analysis/`, and CI checks that they are up
to date.

| Notebook | Definition | Docs |
|---|---|---|
| [crime_trends_by_community_area.ipynb](crime_trends_by_community_area.ipynb) | `lakehouse.analysis.crime_trends` | [analysis-crime-trends.md](../docs/analysis-crime-trends.md) |
| [311_response_by_department.ipynb](311_response_by_department.ipynb) | `lakehouse.analysis.service_response` | [analysis-311-response.md](../docs/analysis-311-response.md) |
| [taxi_demand_by_hour_and_day.ipynb](taxi_demand_by_hour_and_day.ipynb) | `lakehouse.analysis.taxi_demand` | [analysis-taxi-demand.md](../docs/analysis-taxi-demand.md) |
| [311_vs_crime_by_community_area.ipynb](311_vs_crime_by_community_area.ipynb) | `lakehouse.analysis.requests_vs_crime` | [analysis-311-vs-crime.md](../docs/analysis-311-vs-crime.md) |

Regenerate after a change:

```bash
lakehouse analysis crime-trends --ipynb notebooks/crime_trends_by_community_area.ipynb
lakehouse analysis 311-response --ipynb notebooks/311_response_by_department.ipynb
lakehouse analysis taxi-demand --ipynb notebooks/taxi_demand_by_hour_and_day.ipynb
lakehouse analysis 311-vs-crime --ipynb notebooks/311_vs_crime_by_community_area.ipynb
```
