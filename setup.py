from setuptools import setup, find_packages

setup(
    name="iceberg-ingest-framework",
    version="1.0.0",
    description="Serverless data ingestion framework for AWS Iceberg tables with Snowflake integration",
    author="sowdar",
    packages=find_packages(),
    python_requires=">=3.11",
    install_requires=[
        "boto3>=1.28.0",
        "pyarrow>=14.0.0",
        "pyiceberg>=0.5.0",
        "pandas>=2.0.0",
        "pyyaml>=6.0",
        "jsonschema>=4.19.0",
    ],
)
