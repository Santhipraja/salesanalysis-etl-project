"""Generate HTML reports from ETL pipeline results."""
import logging
from pathlib import Path
from datetime import datetime

_logger = logging.getLogger(__name__)


def export_results_to_html(df, category_sales, top_customer, most_sold_product, output_dir: str = "results"):
    """Export all ETL results to an interactive HTML report.

    Parameters
    ----------
    df : pyspark.sql.DataFrame
        The main transformed dataframe with all columns.
    category_sales : pyspark.sql.DataFrame
        Results from category sales groupBy aggregation.
    top_customer : pyspark.sql.DataFrame
        Results from top customer spending aggregation.
    most_sold_product : pyspark.sql.DataFrame
        Results from most sold product aggregation.
    output_dir : str, optional
        Directory where HTML file will be saved. Defaults to "results".

    Returns
    -------
    str
        Path to the generated HTML file.
    """
    results_path = Path(output_dir)
    results_path.mkdir(exist_ok=True)

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    file_path = results_path / f"sales_analysis_{timestamp}.html"

    # Convert Spark DataFrames to Pandas for easier HTML generation
    df_pandas = df.toPandas()
    category_sales_pd = category_sales.toPandas()
    top_customer_pd = top_customer.toPandas()
    most_sold_product_pd = most_sold_product.toPandas()

    # Generate HTML
    html_content = f"""<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Sales Analysis Report</title>
    <style>
        body {{
            font-family: 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif;
            margin: 20px;
            background-color: #f5f5f5;
        }}
        .header {{
            background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
            color: white;
            padding: 30px;
            border-radius: 8px;
            margin-bottom: 30px;
        }}
        .header h1 {{
            margin: 0;
            font-size: 2.5em;
        }}
        .header p {{
            margin: 5px 0 0 0;
            font-size: 0.95em;
            opacity: 0.9;
        }}
        .section {{
            background: white;
            padding: 20px;
            margin-bottom: 20px;
            border-radius: 8px;
            box-shadow: 0 2px 4px rgba(0,0,0,0.1);
        }}
        .section h2 {{
            color: #333;
            border-bottom: 3px solid #667eea;
            padding-bottom: 10px;
            margin-top: 0;
        }}
        table {{
            width: 100%;
            border-collapse: collapse;
            margin-top: 15px;
        }}
        th {{
            background-color: #f8f9fa;
            color: #333;
            padding: 12px;
            text-align: left;
            font-weight: 600;
            border-bottom: 2px solid #dee2e6;
        }}
        td {{
            padding: 10px 12px;
            border-bottom: 1px solid #dee2e6;
        }}
        tr:hover {{
            background-color: #f8f9fa;
        }}
        .stats-grid {{
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(200px, 1fr));
            gap: 15px;
            margin-top: 15px;
        }}
        .stat-card {{
            background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
            color: white;
            padding: 20px;
            border-radius: 8px;
            text-align: center;
        }}
        .stat-value {{
            font-size: 1.8em;
            font-weight: bold;
            margin: 10px 0;
        }}
        .stat-label {{
            font-size: 0.9em;
            opacity: 0.9;
        }}
        .footer {{
            text-align: center;
            color: #666;
            font-size: 0.85em;
            margin-top: 40px;
            padding-top: 20px;
            border-top: 1px solid #ddd;
        }}
    </style>
</head>
<body>
    <div class="header">
        <h1>📊 Sales Analysis Report</h1>
        <p>Generated on {datetime.now().strftime("%Y-%m-%d %H:%M:%S")}</p>
    </div>

    <div class="section">
        <h2>📈 Summary Statistics</h2>
        <div class="stats-grid">
            <div class="stat-card">
                <div class="stat-label">Total Orders</div>
                <div class="stat-value">{df_pandas.shape[0]}</div>
            </div>
            <div class="stat-card">
                <div class="stat-label">Total Revenue</div>
                <div class="stat-value">${df_pandas['total_amount'].sum():.2f}</div>
            </div>
            <div class="stat-card">
                <div class="stat-label">Unique Categories</div>
                <div class="stat-value">{df_pandas['category'].nunique()}</div>
            </div>
            <div class="stat-card">
                <div class="stat-label">Unique Customers</div>
                <div class="stat-value">{df_pandas['customer_name'].nunique()}</div>
            </div>
        </div>
    </div>

    <div class="section">
        <h2>💰 Sales by Category</h2>
        <table>
            <thead>
                <tr>
                    <th>Category</th>
                    <th>Total Sales</th>
                </tr>
            </thead>
            <tbody>
                {_generate_table_rows(category_sales_pd)}
            </tbody>
        </table>
    </div>

    <div class="section">
        <h2>👤 Top Customer (Highest Spending)</h2>
        <table>
            <thead>
                <tr>
                    <th>Customer Name</th>
                    <th>Total Spent</th>
                </tr>
            </thead>
            <tbody>
                {_generate_table_rows(top_customer_pd.head(5))}
            </tbody>
        </table>
    </div>

    <div class="section">
        <h2>📦 Most Sold Products</h2>
        <table>
            <thead>
                <tr>
                    <th>Product</th>
                    <th>Total Quantity Sold</th>
                </tr>
            </thead>
            <tbody>
                {_generate_table_rows(most_sold_product_pd.head(10))}
            </tbody>
        </table>
    </div>

    <div class="section">
        <h2>📋 Full Dataset Preview</h2>
        <p><em>Showing first 20 records</em></p>
        <table>
            <thead>
                <tr>
                    {_generate_header_row(df_pandas.columns)}
                </tr>
            </thead>
            <tbody>
                {_generate_table_rows(df_pandas.head(20))}
            </tbody>
        </table>
    </div>

    <div class="footer">
        <p>This report was automatically generated by the Sales Analysis ETL Pipeline.</p>
    </div>
</body>
</html>
"""

    file_path.write_text(html_content, encoding="utf-8")
    _logger.info(f"HTML report saved to: {file_path}")
    return str(file_path)


def _generate_table_rows(df_pandas):
    """Generate HTML table rows from a pandas DataFrame."""
    rows = []
    for _, row in df_pandas.iterrows():
        row_html = "<tr>"
        for value in row:
            # Format numeric values
            if isinstance(value, float):
                row_html += f"<td>${value:,.2f}</td>"
            else:
                row_html += f"<td>{value}</td>"
        row_html += "</tr>"
        rows.append(row_html)
    return "\n".join(rows)


def _generate_header_row(columns):
    """Generate HTML header row from column names."""
    headers = [f"<th>{col}</th>" for col in columns]
    return "\n".join(headers)
