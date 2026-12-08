

# HarbourCatch

## Fisheries Landings Analytics and Governance



HarbourCatch is an academic Big Data project developed for the Big Data and Cloud Computing course at Manouba School of Engineering, Tunisia.



The project demonstrates how a distributed data pipeline can process fisheries landing records, identify invalid data, generate analytical results, and present information through a role-based dashboard.



## 1. Project Overview



The project uses the following technologies:



- **Python:** Synthetic data generation and supporting scripts.

- **Apache Hadoop:** Distributed storage using HDFS.

- **Apache Spark:** Data cleaning, validation, aggregation, and analytics.

- **Hadoop MapReduce:** Independent aggregation and reconciliation.

- **Apache Parquet and CSV:** Data storage and format comparison.

- **Streamlit:** Interactive analytics dashboard.

- **Docker Compose:** Containerized infrastructure and services.



## 2. Dataset



The dataset is entirely synthetic and was generated specifically for this academic project. It does not represent official Tunisian fisheries statistics.



| Description | Value |

|---|---:|

| Total generated records | 1,005,000 |

| Valid records | 1,000,000 |

| Invalid records | 5,000 |

| Fictional ports | 12 |

| Fictional vessels | 5,000 |

| Species | 12 |

| Fishing zones | 6 |

| Generation seed | 16016 |



The 5,000 invalid records are divided into four categories:



- 1,250 records with invalid dates.

- 1,250 records with missing required values.

- 1,250 records with negative catch quantities.

- 1,250 records containing unknown ports.



The dataset generator is included in the repository.



## 3. Data Pipeline



The project follows a distributed processing workflow:



1\. Generate synthetic fisheries landing records using Python.

2\. Store the raw dataset in Hadoop Distributed File System (HDFS).

3\. Process and validate records using Apache Spark.

4\. Separate valid records from rejected records.

5\. Store cleaned data in the clean layer.

6\. Generate analytical outputs in the Gold layer.

7\. Execute MapReduce aggregations independently.

8\. Compare Spark and MapReduce results.

9\. Display analytical information through the Streamlit dashboard.



### HDFS Storage Structure



The main HDFS project directories include:



- `/fisheries/clean/landings`

- `/fisheries/rejects/landings`

- `/fisheries/gold/`



The Gold layer contains analytical outputs, including the Spark and MapReduce reconciliation results.



## 4. Project Structure



```text

fisheries-proj/

│

├── dashboard/

│   ├── Dockerfile

│   └── app.py

│

├── data/

│   ├── benchmark/

│   ├── dimensions/

│   ├── raw/

│   ├── clean/

│   ├── curated/

│   ├── gold/

│   ├── rejects/

│   └── generation_summary.txt

│

├── docs/

│   ├── evidence/

│   │   ├── admin_dashboard.png

│   │   ├── gouvernance.png

│   │   └── q19_analysis.png

│   └── results/

│

├── hadoop-conf/

│   ├── core-site.xml

│   └── hdfs-site.xml

│

├── jobs/

│   ├── clean_landings.py

│   ├── compare_csv_parquet.py

│   ├── data_quality_summary.py

│   ├── export_clean_csv.py

│   ├── fisheries_mapper.awk

│   ├── fisheries_mapper.py

│   ├── fisheries_reducer.awk

│   ├── fisheries_reducer.py

│   ├── gold_aggregations.py

│   ├── phase2_hdfs_test.py

│   ├── phase2_spark_test.py

│   ├── prepare_mapreduce_input.py

│   ├── spark_mapreduce_reconciliation.py

│   └── spark_query_benchmark.py

│

├── .env.example

├── .gitignore

├── dataset_generator.py

├── docker-compose.spark.yml

├── harbourcatch_verify.py

└── README.md

```



Large generated datasets and temporary processing outputs are excluded from Git. Some generated directories may be empty in a fresh clone.



## 5. Data Quality and Governance



The cleaning process separates valid records from invalid records.



The four rejection categories are:



- Invalid dates.

- Missing required values.

- Negative catch quantities.

- Unknown ports.



The project also includes a role-based dashboard with two user roles:



- **Administrator:** Access to the overall analytical dashboard.

- **Port authority:** Access to information filtered according to the assigned port.



Access filtering is applied according to the selected user role.



## 6. Results and Performance Evaluation



### 6.1 Data Processing



The generated dataset contains 1,005,000 records:



- 1,000,000 valid records.

- 5,000 rejected records.



### 6.2 Spark and MapReduce Reconciliation



An independent MapReduce implementation was used to verify the analytical results produced by Spark.



The three reconciliation checks matched successfully.



### 6.3 CSV and Parquet Comparison



| Metric | CSV | Parquet |

|---|---:|---:|

| File size | 141,523,323 bytes | 25,381,026 bytes |

| Read time | 23.599 seconds | 7.1 seconds |



Parquet was approximately 82.1% smaller than CSV and approximately 3.32 times faster in the measured read benchmark.



### 6.4 Spark Caching Benchmark



| Execution | Time |

|---|---:|

| Without caching | 9.433 seconds |

| With caching | 2.674 seconds |



The measured speedup was approximately 3.53 times.



These measurements are specific to the project's execution environment.



## 7. Dashboard



The Streamlit dashboard provides an interface for exploring the generated fisheries data.



Its main features include:



- Role-based access.

- Administrative analytical views.

- Port authority views.

- Data filtering.

- Fisheries landing analysis.

- Governance-related information.



The dashboard is available at:



http://localhost:8501



Screenshots of the dashboard and governance interface are available in `docs/evidence/`.



## 8. Infrastructure and Services



The project uses Docker Compose to run the Spark services and dashboard.



The Hadoop environment 

is maintained separately and connected to the Spark services through an external Docker network.



### Main Services



| Service | Address |

|---|---|

| Streamlit dashboard | http://localhost:8501 |

| Spark Master UI | http://localhost:8080 |

| Hadoop NameNode UI | http://localhost:9870 |

| YARN ResourceManager UI | http://localhost:8088 |



## 9. Running the Project



### 9.1 Prerequisites



- Docker Desktop

- Docker Compose

- Git

- Python for local scripts

- The Hadoop environment used by the project

- The external Docker network required by the Spark services



### 9.2 Start the Hadoop Environment



Start Docker Desktop and wait until the Docker engine is running.



Open PowerShell:



```powershell

cd C:\\bigdata-lab

docker compose up -d

```



### 9.3 Start Spark and the Dashboard



Open another PowerShell terminal:



```powershell

cd C:\\Users\\GIGABYTE\\fisheries-proj

docker compose -f .\\docker-compose.spark.yml up -d

```



### 9.4 Check Running Containers



```powershell

docker ps

```



### 9.5 Verify HDFS



```powershell

docker exec namenode /opt/hadoop-3.2.1/bin/hdfs dfs -ls /fisheries/gold

```



### 9.6 Access the Interfaces



Open the following addresses in a browser:



- Dashboard: http://localhost:8501

- Spark Master UI: http://localhost:8080

- NameNode UI: http://localhost:9870

- YARN ResourceManager UI: http://localhost:8088



The Hadoop environment and its external Docker network must be available before starting the Spark services.



## 10. Environment Configuration



Dashboard credentials are stored in a local `.env` file.



To create the file from the provided example:



```powershell

Copy-Item .env.example .env

```



Edit `.env` and replace the placeholder values with your own credentials.



The environment variables are:



```text

DASHBOARD_ADMIN_USER

DASHBOARD_ADMIN_PASSWORD

DASHBOARD_PORT_USER

DASHBOARD_PORT_PASSWORD

DASHBOARD_PORT_NAME

```



**Important:** Never commit `.env` or publish real passwords. The repository includes `.env.example` with placeholder values only.



## 11. Reproducing the Dataset



The synthetic dataset can be regenerated using:



```powershell

python .\\dataset_generator.py

```



The generator and its configuration are included in the repository.



Large generated CSV files are intentionally excluded from Git to avoid unnecessary repository size. Reference dimension tables and benchmark summaries are included.



## 12. Repository Contents



The repository contains:



- Python source code.

- Spark and MapReduce processing scripts.

- Hadoop configuration files.

- Docker Compose configuration.

- Dashboard source code.

- Reference dimension tables.

- Benchmark summaries.

- Selected dashboard screenshots.

- Project documentation.



Generated datasets, local credentials, virtual environments, and temporary files are excluded.



## 13. Academic Information



**Project:** HarbourCatch - Fisheries Landings Analytics and Governance



**Course:** Big Data and Cloud Computing



**Institution:** Manouba School of Engineering, Tunisia



**Academic Year:** 2026



---



*HarbourCatch is an academic project developed for educational and demonstration purposes. All fisheries landing records used in the project are synthetic.*



