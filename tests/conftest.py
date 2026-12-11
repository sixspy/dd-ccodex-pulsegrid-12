import pytest
from fastapi.testclient import TestClient


@pytest.fixture()
def client(tmp_path, monkeypatch):
    monkeypatch.setenv("PULSEGRID_DB", str(tmp_path / "pulse.sqlite"))
    monkeypatch.setenv("PULSEGRID_HMAC_KEY", "unit-test-hmac-key-pulsegrid")
    monkeypatch.setenv("PULSEGRID_DEMO", "0")
    from pulsegrid.app import create_app

    application = create_app()
    with TestClient(application) as test_client:
        yield test_client
    application.state.store.close()


@pytest.fixture()
def auth(client):
    response = client.post("/api/gate/login", json={"badge": "grid01", "pin": "grid01"})
    assert response.status_code == 200, response.text
    token = response.json()["token"]
    return {"Authorization": f"Bearer {token}"}


@pytest.fixture()
def back_client(tmp_path, monkeypatch):
    """当班时限压到1秒的调度台，专核 PG-BACK-12 积压窗超时。"""
    monkeypatch.setenv("PULSEGRID_DB", str(tmp_path / "back.sqlite"))
    monkeypatch.setenv("PULSEGRID_HMAC_KEY", "unit-test-hmac-key-pulsegrid")
    monkeypatch.setenv("PULSEGRID_DEMO", "0")
    monkeypatch.setenv("PULSEGRID_BACKLOG_TIMEOUT_S", "1")
    from pulsegrid.app import create_app

    application = create_app()
    with TestClient(application) as test_client:
        test_client.app_instance = application
        yield test_client
    application.state.store.close()


@pytest.fixture()
def back_auth(back_client):
    response = back_client.post("/api/gate/login", json={"badge": "grid01", "pin": "grid01"})
    assert response.status_code == 200, response.text
    token = response.json()["token"]
    return {"Authorization": f"Bearer {token}"}
