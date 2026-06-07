"""
models.py
---------
No static ORM models needed — the pipeline works dynamically against
any table in the database. The only thing we do here is ensure that
when ALTER TABLE adds `is_cleaned`, it has a standard definition.

If you want to add a dedicated jobs/audit table in the future, define it here.
"""
# Intentionally empty — dynamic table approach needs no static models.
