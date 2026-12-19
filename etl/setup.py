import setuptools

setuptools.setup(
    name="ingestion",
    version="0.1.0",
    packages=setuptools.find_packages(include=["ingestion", "ingestion.*", "streaming", "streaming.*"]),
)
