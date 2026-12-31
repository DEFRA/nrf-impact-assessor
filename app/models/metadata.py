"""The schema Alembic manages, with every model module imported.

Alembic's ``env.py`` and the schema snapshot test both read ``target_metadata``
from here. A table registers on ``Base.metadata`` only when its module is
imported, so a model module missing from the imports below drops its tables
from autogenerate and fails the snapshot test. When models move into their own
modules or packages, import each one here.
"""

from app.gcn import models as gcn_models  # noqa: F401 - registers the GCN tables
from app.models import db as service_models  # noqa: F401 - registers service tables
from nrf_impact_core import models as core_models

target_metadata = core_models.Base.metadata
