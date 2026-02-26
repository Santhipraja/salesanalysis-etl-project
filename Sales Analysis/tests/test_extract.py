import os
from pathlib import Path

import pytest

from src.extract import extract_data


def test_extract_missing_file(spark_session, tmp_path, monkeypatch):
    # call with a filename that doesn't exist should raise FileNotFoundError
    with pytest.raises(FileNotFoundError):
        extract_data(spark_session, filename="nonexistent.csv")


def test_extract_success(spark_session, tmp_path, monkeypatch, caplog):
    # create a temporary CSV file in the project's data directory
    project_root = Path(__file__).parent.parent
    data_dir = project_root / "data"
    data_dir.mkdir(exist_ok=True)

    test_file = data_dir / "test_orders.csv"
    # simple CSV content matching expected columns
    test_file.write_text("""order_id,quantity,price,category,customer_name,product,order_date
1,2,10.0,books,Alice,Book A,2021-01-01
2,1,20.0,electronics,Bob,Widget,2021-02-15
""")

    # ensure logger will capture info
    caplog.set_level("INFO")

    df = extract_data(spark_session, filename="test_orders.csv")
    # DataFrame should have two rows and columns from CSV
    assert df.count() == 2
    assert "order_id" in df.columns
    assert "price" in df.columns

    # cleanup
    test_file.unlink()
