"""WSGI entry point of the pylova e2e lane (e2e/pylova/Dockerfile).

gunicorn serves e2e_wsgi:app instead of upstream's pyfedi:app. It is
PyLova's own app, imported unchanged, with its one Flask-Limiter instance
switched off. PyLova has no RATELIMIT_ENABLED setting (pylova config.py has
no such key, so Flask-Limiter's init_app never sees one), and its limits
are per client address (X-Forwarded-For first, pylova app/__init__.py:42-46):
the whole suite comes from a handful of addresses, so community create
(10/day, pylova app/api/alpha/routes.py:269), post create (3/minute, :631)
and comment create (3/minute, :876) would throttle the suite. Flask-Limiter
checks `Limiter.enabled` before it applies any limit, decorator or context
manager alike. gunicorn runs with --preload, so this runs once in the
master before the workers fork.
"""

from pyfedi import app  # noqa: F401  (gunicorn serves this name)

from app import limiter

limiter.enabled = False
