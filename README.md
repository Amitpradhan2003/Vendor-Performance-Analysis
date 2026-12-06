# Vendor Performance Analysis

An end-to-end vendor analytics project: raw data is ingested and cleaned in Python, explored with EDA, summarised per vendor, and visualised in a Power BI dashboard. The goal is to identify top-performing and low-performing vendors using Gross Profit, Sales, Purchases and Profit Margin.

![Dashboard](https://drive.google.com/file/d/1C9xAsw_2jNFdU4y7bkc-P9ThwMTDHBFA/view?usp=drive_link)

## Objective

Help a business decide which vendors deserve more investment and which are hurting profitability, by answering questions such as:

- Which vendors generate the most sales and gross profit?
- Which vendors have low profit margins?
- How does purchasing volume compare with sales across vendors?
- [Add any other question your analysis answers]

## Key Metrics

| Metric | Meaning |
|---|---|
| Sales | Revenue generated from a vendor's products |
| Purchases | Amount spent buying from the vendor |
| Gross Profit | Sales minus the cost of purchases |
| Profit Margin | Gross Profit as a percentage of Sales |

> Check these definitions against how you calculated them in `get_vendor_summary.py` and edit if they differ.

## Dataset

- **Source:** [Add where the data came from, e.g. Kaggle link or company dataset]
- **Size:** [Add number of rows / vendors / products]
- **Tables / files used:** [List them, e.g. purchases, sales, vendor invoices, pricing]

## Project Structure

```
Vendor-Performance-Analysis/
├── Data_Ingestion.ipynb              # Loads raw data into the working dataset
├── Exploratory_Data_Analysis.ipynb   # Data cleaning and EDA
├── ingestion_db.py                   # Script for data ingestion
├── get_vendor_summary.py             # Builds the vendor-level summary table
├── Vendor Performance Analysis.ipynb # Final analysis and findings
└── Screenshot ... .png               # Power BI dashboard preview
```

## Workflow

1. **Ingest:** raw files are loaded using `ingestion_db.py`.
2. **Clean and explore:** missing values, duplicates and data types are handled; distributions and outliers are examined in `Exploratory_Data_Analysis.ipynb`.
3. **Summarise:** `get_vendor_summary.py` produces one row per vendor with sales, purchases, gross profit and profit margin.
4. **Visualise:** the summary table is loaded into Power BI to build the vendor performance dashboard.

## Key Findings

> Replace these with your real results. Specific numbers make this section the most valuable part of the README.

- [Top vendors: e.g. "The top 10 vendors account for X% of total purchases."]
- [Low performers: e.g. "N vendors have a profit margin below X%."]
- [Any unusual pattern: e.g. "Vendor Y has high purchase volume but low sales."]
- [Recommendation: e.g. "Renegotiate pricing with low-margin vendors."]

## Tech Stack

- **Python:** Pandas, NumPy, Jupyter Notebook
- **Power BI:** dashboard and visualisation
- [Add SQL / SQLite / MySQL here only if your scripts use it]

## How to Run

```bash
# 1. Clone the repository
git clone https://github.com/Amitpradhan2003/Vendor-Performance-Analysis.git
cd Vendor-Performance-Analysis

# 2. Install dependencies
pip install pandas numpy jupyter

# 3. Ingest the data, then build the vendor summary
python ingestion_db.py
python get_vendor_summary.py
```

Then open the notebooks in Jupyter to follow the analysis, and open the Power BI file to view the dashboard.

> Verify these steps match how your scripts actually run (file paths, extra libraries) before publishing.

## Author

**Amit Kumar Pradhan**
[LinkedIn](http://www.linkedin.com/in/amit-pradhan-7a4147277) | [GitHub](https://github.com/Amitpradhan2003)
