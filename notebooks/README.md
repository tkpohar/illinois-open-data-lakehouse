# Notebooks

Generated Jupyter notebooks over the gold layer. Don't edit them by hand: each one is
generated from a definition in `src/lakehouse/analysis/`, and CI checks that they are up
to date.

| Notebook | Definition | Docs |
|---|---|---|
| [crime_trends_by_community_area.ipynb](crime_trends_by_community_area.ipynb) | `lakehouse.analysis.crime_trends` | [analysis-crime-trends.md](../docs/analysis-crime-trends.md) |

Regenerate after a change:

```bash
lakehouse analysis crime-trends --ipynb notebooks/crime_trends_by_community_area.ipynb
```
