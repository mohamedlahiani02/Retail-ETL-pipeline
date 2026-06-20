import os
from setuptools import setup, find_packages

version = "0.2.0"
git_hash = os.environ.get("GIT_HASH", "")
if git_hash:
    version = f"{version}+{git_hash}"

setup(
    name="promo_metrics",
    version=version,
    packages=find_packages(),
    entry_points={
        "console_scripts": [
            "run_gold_metrics = promo_metrics.gold_calculator:main"
        ]
    }
)
