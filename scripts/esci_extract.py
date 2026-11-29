"""Extract a slice of the Amazon ESCI product catalog to JSON Lines.

DuckDB reads the remote Parquet file with HTTP range requests, so only the
selected columns of the first row groups are transferred.
"""

import argparse
import sys

import duckdb

ESCI_PRODUCTS_URL = (
    "https://media.githubusercontent.com/media/amazon-science/esci-data/main/"
    "shopping_queries_dataset/shopping_queries_dataset_products.parquet"
)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--limit", type=int, default=100_000)
    parser.add_argument("--locale", default="us")
    parser.add_argument("--out", default="data/products.jsonl")
    parser.add_argument("--source", default=ESCI_PRODUCTS_URL)
    args = parser.parse_args()

    if args.limit <= 0:
        print("--limit must be positive", file=sys.stderr)
        return 2

    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(
        f"""
        COPY (
            SELECT product_id, product_title, product_brand, product_color,
                   left(coalesce(product_description, ''), 2000) AS product_description,
                   left(coalesce(product_bullet_point, ''), 2000) AS product_bullet_point
            FROM read_parquet(?)
            WHERE product_locale = ? AND product_title IS NOT NULL
            LIMIT {int(args.limit)}
        ) TO '{args.out}' (FORMAT JSON)
        """,
        [args.source, args.locale],
    )
    count = con.execute(f"SELECT count(*) FROM read_json_auto('{args.out}')").fetchone()[0]
    print(f"wrote {count} products to {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
