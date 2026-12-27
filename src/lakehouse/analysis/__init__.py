"""SQL analysis notebooks over the gold layer.

A notebook is a list of Markdown and SQL cells (:mod:`lakehouse.analysis.notebook`).
The same definition is executed by ``lakehouse analysis`` into a Markdown report and
exported as a Jupyter notebook (``notebooks/*.ipynb``) for interactive use.
"""

from lakehouse.analysis import crime_trends, requests_vs_crime, service_response, taxi_demand

NOTEBOOKS = {nb.NAME: nb.NOTEBOOK for nb in (crime_trends, service_response,
                                                 taxi_demand, requests_vs_crime)}
