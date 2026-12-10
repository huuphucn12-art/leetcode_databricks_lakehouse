import pytest


def pytest_addoption(parser):
    databricks = parser.getgroup("databricks")
    databricks.addoption("--catalog", action="store", required=True)
    databricks.addoption("--bronze", action="store", required=True)
    databricks.addoption("--silver", action="store", required=True)
    databricks.addoption("--gold", action="store", required=True)
    databricks.addoption("--storage", action="store", required=True)
    databricks.addoption("--quarantine", action="store", required=True)


@pytest.fixture
def catalog(request):
    return request.config.getoption("--catalog")


@pytest.fixture
def bronze(request):
    return request.config.getoption("--bronze")


@pytest.fixture
def silver(request):
    return request.config.getoption("--silver")


@pytest.fixture
def gold(request):
    return request.config.getoption("--gold")


@pytest.fixture
def storage(request):
    return request.config.getoption("--storage")

@pytest.fixture
def quarantine(request):
    return request.config.getoption("--quarantine")