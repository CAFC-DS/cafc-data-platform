def pytest_configure(config):
    config.addinivalue_line("markers", "real_headers: read real CSV headers (Reep store tests)")
