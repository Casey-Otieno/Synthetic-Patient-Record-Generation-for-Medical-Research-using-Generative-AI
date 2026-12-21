from streamlit.testing.v1 import AppTest

from synthhealth import data


def test_dashboard(monkeypatch, tmp_path):
    monkeypatch.setattr(data, "OUT", tmp_path)
    app = AppTest.from_file(str(data.ROOT / "dashboard.py"), default_timeout=60).run()
    assert not app.exception and app.info
