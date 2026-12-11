import pandas as pd


def normalize(df: pd.DataFrame) -> pd.DataFrame:
    """Index a source_data_versions.csv by dataset, renaming the dataset column
    (schema_name or dataset) to datalibrary_name and v to version."""
    dataset_column = "schema_name" if "schema_name" in df.columns else "dataset"
    df = df.rename(columns={dataset_column: "datalibrary_name", "v": "version"})
    return df.sort_values(by="datalibrary_name").set_index("datalibrary_name")
