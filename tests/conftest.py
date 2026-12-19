"""Never import credentials, paths or writer targets from the operator's .env in tests."""
import os

os.environ["PYTHON_DOTENV_DISABLED"] = "1"
