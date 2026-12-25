# Notebooks

Generated Jupyter notebooks over the gold layer. Don't edit them by hand: each one is
generated from a definition in `src/lakehouse/analysis/`, and CI checks that they are up
to date.

| Notebook | Definition | Docs |
|---|---|---|
| [crime_trends_by_community_area.ipynb](crime_trends_by_community_area.ipynb) | `lakehouse.analysis.crime_trends` | [analysis-crime-trends.md](../docs/analysis-crime-trends.md) |
| [311_response_by_department.ipynb](311_response_by_department.ipynb) | `lakehouse.analysis.service_response` | [analysis-311-response.md](../docs/analysis-311-response.md) |

Regenerate after a change:

```bash
lakehouse analysis crime-trends --ipynb notebooks/crime_trends_by_community_area.ipynb
lakehouse analysis 311-response --ipynb notebooks/311_response_by_department.ipynb
```
