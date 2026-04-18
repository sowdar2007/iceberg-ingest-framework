from setuptools import setup, find_packages

setup(
    name="iceberg-ingest-framework",
    version="1.0.0",
    description="Serverless data ingestion framework for AWS Iceberg tables with Snowflake integration",
    author="sowdar",
    packages=find_packages(),
    python_requires=">=3.9",
    install_requires=[],
)
