"""SkillCorner API settings, from python/extract/skillcorner/.env or the
environment (GitHub Actions sets them as secrets).

Licensed seasons are discovered live by editions.discover(); nothing about
coverage is hardcoded here.
"""
import os

from dotenv import load_dotenv

load_dotenv(os.path.join(os.path.dirname(__file__), ".env"), override=False)

SKILLCORNER_BASE_URL = os.getenv("SKILLCORNER_BASE_URL", "https://skillcorner.com/api")
SKILLCORNER_API_KEY = os.getenv("SKILLCORNER_API_KEY")
