import pytest
from src.utils.spark import get_spark_session

@pytest.fixture(scope="session")
def spark():
    session = get_spark_session("PytestSharedSparkSession")
    yield session
    try:
        session.stop()
    except Exception:
        pass
