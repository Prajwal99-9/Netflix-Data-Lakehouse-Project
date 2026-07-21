# Netflix_Azure_Data_Engineering_Project
# Netflix Data Medallion Architecture on Azure

## 📌 Project Overview

This project demonstrates the implementation of a complete Medallion Architecture pipeline using the Microsoft Azure data ecosystem. The solution follows the Bronze, Silver, and Gold data-layer approach and uses Azure Data Factory, Azure Databricks, Delta Lake, Delta Live Tables, Unity Catalog, and Power BI.

Netflix datasets hosted in a GitHub repository were used as the source data. The pipeline ingests raw files, processes and cleans the data, applies data-quality rules, and finally prepares analytics-ready datasets for reporting.

---

## 🎯 Project Objectives

The main objectives of this project were to:

1. Extract Netflix datasets from GitHub and store them in Azure Data Lake Storage Gen2.
2. Load the main Netflix dataset into the Bronze layer using Databricks Auto Loader.
3. Process and clean the raw data using Azure Databricks.
4. Store the transformed data in the Silver layer using Delta format.
5. Create Gold-layer tables using Delta Live Tables.
6. Apply data-quality expectations to improve the reliability of the final datasets.
7. Connect the Gold layer with Power BI for reporting and dashboard development.

---

## ⚙️ Technologies and Services Used

The following Azure and Databricks services were used in this implementation:

* Azure Resource Group
* Azure Data Factory
* Azure Data Lake Storage Gen2
* Azure Databricks
* Databricks Unity Catalog
* Databricks Access Connector
* Databricks Notebooks
* Databricks Workflows and Jobs
* Databricks Auto Loader
* Delta Lake
* Delta Live Tables
* Power BI
* GitHub

The storage account was organized using the following containers:

* `raw`
* `bronze`
* `silver`
* `metastore`

---

## 🏗️ End-to-End Architecture

The complete data flow follows the Medallion Architecture pattern:

```text
GitHub
   ↓
Azure Data Factory
   ↓
Azure Data Lake Storage
   ↓
Bronze Layer
   ↓
Azure Databricks Transformations
   ↓
Silver Layer
   ↓
Delta Live Tables
   ↓
Gold Layer
   ↓
Power BI
```

---

## 1️⃣ Azure Environment and Resource Setup

The first step was to create an Azure Resource Group to manage all project-related resources in one location.

The following resources were then provisioned:

* Azure Data Factory for data ingestion and pipeline orchestration
* Azure Data Lake Storage Gen2 for storing raw and processed datasets
* Azure Databricks Workspace for transformation and data engineering
* Databricks Access Connector for secure communication between Databricks and ADLS

The storage account was divided into separate containers for raw, Bronze, Silver, and metastore data.

To allow Azure Databricks to access the storage account, the required permissions were configured through Azure IAM. The Storage Blob Data Contributor role was assigned to the Databricks Access Connector.

This setup enabled secure access to Azure Data Lake Storage without storing credentials directly inside the notebooks.

---

## 2️⃣ Data Ingestion Using Azure Data Factory

Azure Data Factory was used to retrieve the Netflix datasets from GitHub and load them into Azure Data Lake Storage.

Linked Services were created for:

* GitHub as the source
* Azure Data Lake Storage Gen2 as the destination

Instead of creating separate pipelines for every dataset, a parameter-driven pipeline was developed.

The pipeline used parameters such as:

* `file_name`
* `folder_name`

Dynamic expressions were used to construct source URLs and destination paths during runtime.

A ForEach activity was added to iterate through an array called `type_array`. This approach allowed multiple datasets to be processed in a single execution.

A Validation Activity was also included to verify whether the `netflix_titles.csv` file was available in the raw-data location before continuing with the ingestion process.

A Web Activity was used to retrieve file and repository-related metadata from GitHub.

With this design, all required Netflix datasets could be loaded dynamically without maintaining individual pipelines or separate configuration files for every source.

---

## 3️⃣ Bronze-Layer Processing with Databricks Auto Loader

The primary dataset, `netflix_titles`, was loaded into the Bronze layer using Databricks Auto Loader.

Auto Loader was selected because it can efficiently identify and process newly arriving files without repeatedly scanning the complete source directory.

Unity Catalog was configured to provide centralized governance and controlled access to the data.

The Unity Catalog setup included:

* Creating a metastore
* Linking the metastore with the dedicated ADLS metastore container
* Creating a storage credential using the Databricks Access Connector
* Registering external locations for the project containers
* Assigning the necessary permissions

The Auto Loader notebook read the CSV files incrementally and stored the resulting data in Delta format.

A typical Auto Loader implementation followed this pattern:

```python
df = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("header", "true")
    .option("inferSchema", "true")
    .load(source_path)
)

(
    df.writeStream
    .format("delta")
    .option("checkpointLocation", checkpoint_path)
    .outputMode("append")
    .start(target_path)
)
```

The checkpoint location helped maintain processing state and prevented the same files from being processed repeatedly.

---

## 4️⃣ Bronze-to-Silver Data Transformation

Azure Databricks notebooks and workflows were used to move data from the Bronze layer to the Silver layer.

The Silver layer contained cleaned, standardized, and transformed datasets stored in Delta format.

### Notebook: `2_silver`

The `2_silver` notebook was developed as a reusable notebook.

Databricks widgets were used to receive runtime values such as:

* `sourcefolder`
* `targetfolder`

The notebook read each dataset from the Bronze layer, applied the required transformations, and stored the result in the Silver container.

Using widgets made the notebook reusable for multiple files.

Example:

```python
dbutils.widgets.text("sourcefolder", "")
dbutils.widgets.text("targetfolder", "")

source_folder = dbutils.widgets.get("sourcefolder")
target_folder = dbutils.widgets.get("targetfolder")
```

### Notebook: `3_LookupNoteBook`

The lookup notebook maintained the list of datasets that needed to be processed.

It returned the file list dynamically to the Databricks workflow. This avoided manually creating one workflow task for every dataset.

### Databricks Workflow

The Databricks Job consisted of two main tasks:

#### `Lookup_Location`

This task executed the lookup notebook and returned the array of file names.

#### `SilverNotebook`

This task received the output from the lookup task and executed the Silver notebook once for every file in the array.

This design made the transformation workflow scalable and easier to maintain.

### Notebook: `4_silver`

A separate notebook was created for the main `netflix_titles` dataset because it required additional PySpark transformations.

The transformations included activities such as:

* Removing invalid or unnecessary records
* Standardizing column values
* Handling null values
* Converting columns into suitable data types
* Splitting multi-value columns when required
* Creating additional derived columns
* Preparing the data for downstream Gold-layer processing

The final transformed dataset was written to the Silver layer in Delta format.

---

## 5️⃣ Gold-Layer Development with Delta Live Tables

Delta Live Tables was used to create trusted, analytics-ready tables in the Gold layer.

A DLT pipeline was created and connected to the Gold-layer notebook.

For the `netflix_titles` dataset, the pipeline included:

* A staging table
* Additional derived or flag columns
* A final curated table
* Data-quality expectations

Data-quality rules were applied to identify or reject records that did not satisfy the required business conditions.

An example DLT expectation is shown below:

```python
import dlt

@dlt.table(
    name="gold_netflix_titles",
    comment="Curated Netflix titles data for reporting"
)
@dlt.expect_or_drop("valid_show_id", "show_id IS NOT NULL")
@dlt.expect("valid_title", "title IS NOT NULL")
def create_gold_netflix_titles():
    return dlt.read("staging_netflix_titles")
```

The DLT pipeline was validated and executed successfully, generating the final Gold-layer tables.

Using Delta Live Tables provided the following benefits:

* Built-in pipeline monitoring
* Data lineage tracking
* Automatic dependency management
* Data-quality validation
* Easier maintenance
* Reliable incremental processing

---

## 6️⃣ Power BI Integration

The final Gold-layer data was connected to Power BI using Databricks Partner Connect.

The connection allowed Power BI to access the curated datasets available in Databricks.

The Gold tables were used to create reports and visualizations based on Netflix content data.

Possible dashboard metrics include:

* Total number of movies and TV shows
* Movies versus TV shows
* Titles released by year
* Content distribution by country
* Ratings distribution
* Top genres and categories
* Directors with the highest number of titles
* Content additions by year
* Duration analysis
* Release trends over time

Because the reports were built on the Gold layer, users accessed only cleaned, validated, and business-ready data.

---

## ✅ Key Learnings

This project provided practical experience in building a modern Azure Lakehouse solution.

Some of the important lessons from the implementation were:

### Dynamic ADF Pipelines

Parameterized pipelines reduce duplicate development effort. A single pipeline can ingest multiple datasets by passing file names and folder paths dynamically.

### Databricks Auto Loader

Auto Loader is effective for incremental ingestion because it automatically detects newly added files and processes them efficiently.

### Unity Catalog

Unity Catalog provides centralized governance, permission management, lineage, and secure access across Databricks workspaces and data assets.

### Delta Lake

Delta Lake improves the reliability of data-lake processing by providing ACID transactions, schema enforcement, version history, and scalable processing.

### Databricks Workflows

Notebook tasks, task values, and ForEach processing make it possible to build reusable and metadata-driven transformation workflows.

### Delta Live Tables

DLT simplifies the creation of production-ready pipelines by combining transformation logic, dependency management, monitoring, and data-quality expectations.

### Medallion Architecture

Separating data into Bronze, Silver, and Gold layers improves data traceability, maintainability, quality, and usability.

---

## 📂 Suggested Repository Structure

```text
Netflix-Data-Medallion-Architecture-on-Azure/
│
├── adf/
│   ├── datasets/
│   ├── linked-services/
│   ├── pipelines/
│   └── triggers/
│
├── databricks/
│   ├── 1_bronze_autoloader.py
│   ├── 2_silver.py
│   ├── 3_lookup_notebook.py
│   ├── 4_silver_netflix_titles.py
│   └── 5_gold_dlt.py
│
├── screenshots/
│   ├── architecture.png
│   ├── adf-pipeline.png
│   ├── databricks-job.png
│   ├── dlt-pipeline.png
│   └── powerbi-dashboard.png
│
├── powerbi/
│   └── netflix-dashboard.pbix
│
├── sample-data/
│   └── README.md
│
├── architecture/
│   └── pipeline-architecture.png
│
└── README.md
```

---

## 🔐 Security Considerations

Sensitive information should not be committed to the GitHub repository.

Avoid uploading:

* Azure subscription IDs
* Tenant IDs
* Client secrets
* Storage-account keys
* Personal access tokens
* Databricks access tokens
* Connection strings
* Power BI credentials

Environment-specific values should be stored using secure services such as:

* Azure Key Vault
* Databricks Secret Scopes
* Azure Managed Identities
* Databricks Access Connector

---

## ✨ Conclusion

This project demonstrates how Azure services can be combined to build an end-to-end Lakehouse data pipeline.

Azure Data Factory manages source ingestion, Azure Data Lake Storage provides scalable storage, Azure Databricks performs data engineering, Delta Live Tables creates reliable Gold-layer datasets, and Power BI delivers reporting and analytical insights.

The Medallion Architecture approach ensures that raw data is preserved, transformed data remains reusable, and business users receive trusted, high-quality datasets for reporting.

The overall solution is scalable, secure, reusable, and suitable for modern cloud-based data engineering workloads.
