TourisStay data exports
=======================

These files are a SNAPSHOT of the TourisStay database. They do not update
themselves. When the data is reloaded, ask the person who sent them for a new
set. The snapshot date of every city is listed in the manifest files.

What is here
------------
  views/                         one CSV per Power BI view, plus export_manifest.json
  datapath_<date>.dump           full database dump (PostgreSQL custom format)
  datapath_<date>.dump.sha256    checksum of the dump
  datapath_<date>.manifest.json  row counts, versions and snapshot dates for the dump


If you only use Power BI
------------------------
1. In Power BI Desktop: Get data > Text/CSV, and import each CSV file from the
   views folder.
2. Name each table exactly as the view (file name without .csv), for example
   vw_listings, vw_kpi_summary. The DAX measures use these names.
3. Do not press Refresh against a database you don't have. Refresh only from
   the CSV files.
4. vw_neighbourhood_density.csv has the complete boundary in the geojson column.


If you need the real database
-----------------------------
1. Verify the dump before restoring. Both values must be identical:
     bash / Git Bash:  sha256sum -c datapath_<date>.dump.sha256
     PowerShell:       (Get-FileHash datapath_<date>.dump -Algorithm SHA256).Hash
                       Get-Content datapath_<date>.dump.sha256
   If they differ, the file is damaged. Ask for it again.

2. Clone the repository, then copy .env.example to .env (and set your own
   password in .env).

3. Start the database:
     docker compose up -d db

4. Copy the dump into the container and restore it (replace <user> and <db>
   with POSTGRES_USER and POSTGRES_DB from your .env):
     docker cp datapath_<date>.dump datapath:/tmp/datapath.dump
     docker exec datapath pg_restore -U <user> -d <db> --clean --if-exists --no-owner /tmp/datapath.dump
     docker exec datapath rm /tmp/datapath.dump
   (In Git Bash, run "export MSYS_NO_PATHCONV=1" first.)

   Messages about the PostGIS extension are expected and harmless: "extension
   postgis already exists", and "cannot drop extension postgis because other
   objects depend on it" followed by "errors ignored on restore: 1". The
   extension stays in place and the data is restored. Any other error is real.

5. Check the row counts against row_counts_tables and
   row_counts_materialized_views in datapath_<date>.manifest.json, for example:
     docker exec datapath psql -U <user> -d <db> -c "SELECT count(*) FROM dim_listings"


Limits of a restored database
-----------------------------
The staging schema is not in the dump, so after a restore it is empty. The
monthly calendar (fact_calendar_365) is included and works, but it cannot be
rebuilt (aggregate_calendar.py) from a restored database. To rebuild it you
need the full pipeline and the raw data.
