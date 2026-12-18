"""Empaqueta el código del pipeline para los workers de Dataflow (--setup_file=./setup.py).

El catálogo de equipos se lee al construir el pipeline y viaja serializado dentro del DoFn de
anomalías, así que los workers no necesitan simulator/equipos.yaml.
"""

import setuptools

setuptools.setup(
    name="mineria-streaming-pipeline",
    version="0.1.0",
    packages=["comun", "pipeline", "pipeline.transforms", "pipeline.schemas"],
    install_requires=["pydantic>=2.10", "pyyaml>=6.0"],
)
