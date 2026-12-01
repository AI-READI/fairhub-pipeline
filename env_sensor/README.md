# Environmental sensor

Converts the self-documenting CSV files produced by the AI-READI environmental sensor into the standardized dataset format. It also extracts metadata and creates data plots.

| File                             | Purpose                                                                                                             |
| -------------------------------- | ------------------------------------------------------------------------------------------------------------------- |
| `es_root.py`                     | `EnvironmentalSensor` class with the `convert`, `metadata` and `dataplot` operations. This is the main entry point. |
| `es_converter.py`                | Conversion of the raw sensor CSV files                                                                              |
| `es_metadata.py`                 | Metadata extraction from the self-documenting CSV headers                                                           |
| `es_utils_plot.py`               | Data-quality plots                                                                                                  |
| `es_standards.py`, `es_utils.py` | Shared definitions and helpers                                                                                      |
| `es_doc_header.txt`              | Header template written into converted files                                                                        |
| `es_sensor_id.csv`               | Registry that maps each unit's label to its internal sensor ID and distribution site. It has no participant data.   |
| `standardize_location.py`        | Cleans free-text sensor placement locations into a smaller set of standard values                                   |
| `pipeline_demo_env.ipynb`        | Walk-through of converting a single file                                                                            |
