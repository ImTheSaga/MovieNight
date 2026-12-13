# Data setup

The MovieLens dataset and generated Spark data are not included in the team ZIP.

1. Download MovieLens 32M from https://grouplens.org/datasets/movielens/32m/.
2. Extract the archive so these files are available:
   - `data/ml-32m/movies.csv`
   - `data/ml-32m/ratings.csv`
   - `data/ml-32m/tags.csv`
   - `data/ml-32m/links.csv`
3. Follow the setup and loading instructions in the [project README](../README.md).

Spark jobs generate data under `data/silver/` and models under `data/models/`.
These outputs can be recreated and are not included in the ZIP.

## Licence and citation

MovieLens 32M is provided by GroupLens Research at the University of Minnesota.
Use of the dataset is subject to the GroupLens terms of use:
https://grouplens.org/about/terms-of-use/

If you use this dataset in the report or slides, cite:

> F. Maxwell Harper and Joseph A. Konstan. 2015. The MovieLens Datasets:
> History and Context. ACM Transactions on Interactive Intelligent Systems
> (TiiS) 5, 4: 19:1-19:19. https://doi.org/10.1145/2827872
