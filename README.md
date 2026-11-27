# UniAnalytics

UniAnalytics is a private university analytics dashboard for students, employees, and payroll. A separate Flask **Manager** handles uploads, 1C connections, imports, Airflow users, and database credentials. Airflow imports the data into PostgreSQL; the dashboard starts empty. There is no demo mode.

- [Start and sign in](#1-start-and-sign-in)
- [Import private data](#2-import-private-data)
- [Manage users and passwords](#3-manage-users-and-passwords)
- [Data storage and backups](#4-data-storage-and-backups)
- [Deploy on a server](#5-deploy-on-a-server)
- [Test and troubleshoot](#6-test-and-troubleshoot)

## 1. Start and sign in

**Requirements:** Linux, a local Docker Engine with Compose v2, Python 3.12 or newer with `venv`, and a non-root user with Docker access. The first start needs internet access for images and Python packages. Run from the repository root:

```sh
./start.sh
```

The menu offers these options (you can also run them directly):

| Option | Command | What it does |
| --- | --- | --- |
| 1. Manual (default) | `./start.sh manual` | Enter the master password and keep the stack attached to your terminal. `Ctrl+C` stops and locks it. |
| 2. Background | `./start.sh background` | Enter the master password once. Docker keeps running after the terminal closes. The local supervisor logs to `.private/background.log`. |
| 3. Restart background | `./start.sh restart` | Restart the running background stack without retyping the password. Keeps data and credentials, but signs you out of the Manager and dashboard. |
| 4. Start over | `./start.sh reset` | **Permanently erase this deployment** and start a fresh manual stack. Requires typing `ERASE` and setting a new master password. |
| 5. Stop background | `./start.sh stop` | Stop and lock the background stack without deleting its data. |

1. On the first manual or background start, **set and confirm a master password**. Use a long, unique passphrase. On later starts, enter the same password to unlock the vault. Typing is hidden. No `.env` setup is needed.
2. Wait for the URLs to appear. The script starts PostgreSQL, Airflow, the Manager, and the dashboard. It generates unique internal passwords and never prints them.
3. Open the [Manager](http://127.0.0.1:5000/manager/) and sign in with the master password. The same session opens the [dashboard](http://127.0.0.1:5000/dashboard/). The dashboard doesn't have separate user accounts. Use the **English / Русский** switch in the top-right corner. Both pages remember your choice; imported names and categories stay as entered.
4. If you want the [Airflow UI](http://localhost:8080/), first set a password for `operator` in **Manager → Airflow users**. The master password does not sign you in to Airflow. You don't need the Airflow UI to import records from the Manager.

**Forgot the master password?** There is no password bypass. Restore a vault backup with its matching password, or choose **Start over** if you can lose the data. Reset deletes this checkout's vault, accounts, sessions, databases, Airflow logs, uploaded CSVs, and exports. It does not delete original files or external backups. Reset stops a background stack automatically; stop a manual stack with `Ctrl+C` first.

A full stop or reboot requires the master password again. Restart only works while the background stack is already unlocked. It uses the same ports and does not rebuild images. Don't kill the supervisor with `kill -9` and expect the running containers to lock.

## 2. Import private data

![How sign-in, Airflow imports, PostgreSQL, and the dashboard fit together](assets/data-flow.svg)

### CSV: prepare, upload, and run

1. In **Manager → Imports**, download a template. The repository also contains [example files](examples/hand_load/) with fictional records. Keep real CSVs **outside the checkout**, for example in `$HOME/unianalytics-inputs/`. To prepare a student file:

   ```sh
   (
     umask 077
     mkdir -p "$HOME/unianalytics-inputs"
     cp -i examples/hand_load/students_load.csv.example "$HOME/unianalytics-inputs/students_load.csv"
   )
   ```

2. Edit the private copy and replace the fictional rows. Keep the original header names. Use comma-separated UTF-8, a UUID in `ФизическоеЛицо_Key` on every row, `YYYY-MM-DD` dates, and `.` for decimals. Choose one of these import types:

   | Template | Effect |
   | --- | --- |
   | [`students_load.csv`](examples/hand_load/students_load.csv.example) | Add or update students. |
   | [`employes_load.csv`](examples/hand_load/employes_load.csv.example) | Add or update employees (`employes` is the loader's spelling). |
   | [`students_delete.csv`](examples/hand_load/students_delete.csv.example) | Delete students: one UUID per row below the header. |
   | [`employes_delete.csv`](examples/hand_load/employes_delete.csv.example) | Delete employees: one UUID per row below the header. |

3. In **Imports**, select the matching **Input type**, choose the file, and click **Validate and save**. It replaces the previous uploaded copy for that type in private storage. Uploading does not change the database yet.
4. Click **Run import**, then **Refresh status** until the run says `success`. Open the dashboard. The bundled load examples show **2 students and 5 employees** on a fresh database; use them only for testing, not in a database with real records.

### 1C: connect and fetch

1. In **Manager → 1C connections**, enter the full authorized **HTTPS OData collection URL**, username, and password for students, employees, or both. Use a limited-access 1C account. Example URL: `https://1c.example.invalid/odata/StudentAnalytics`. Don't put credentials, query parameters, or fragments in the URL.
2. Click **Test and save**. The Manager checks the HTTPS connection and keeps the password encrypted. To view it, click **Show password** and re-enter the master password. To change the password on the 1C server, change it there first, then enter the replacement in the Manager.
3. In **Imports**, check **Fetch fresh data from 1C first** and click **Run import**. Airflow exports 1C records as JSON, merges them with uploaded CSVs, and updates PostgreSQL. With the checkbox off, the loader still reads any **existing** JSON exports; it just doesn't contact 1C.

### DAGs in Airflow

| DAG | What it does |
| --- | --- |
| `unianalytics_import` | The Manager's **Run import** button: optionally fetch 1C, then load PostgreSQL. |
| `load_1C_data_dag` | Fetch configured 1C sources and save exports without changing PostgreSQL. |
| `load_to_database` | Load existing JSON exports and uploaded CSVs without contacting 1C. |
| `cleaner_dag` | Prune old export files without touching uploaded CSVs or database rows. |

None of these DAGs runs on a schedule. When using the separate steps, wait for `load_1C_data_dag` to succeed before triggering `load_to_database`. Run manual steps and cleanup only when no other UniAnalytics import is running. Sign in as `operator` to run them, or as a `Viewer` to inspect them. In the Airflow DAGs page, clear any search, tag, or status filters if a DAG is missing.

The loader matches records by UUID. Nonblank CSV fields override JSON fields; deletion files take precedence. Keep a UUID in the delete CSV while it still appears in any input. A delete CSV removes database rows, not source records, exports, or backups.

## 3. Manage users and passwords

| Manager section | Action |
| --- | --- |
| **Airflow users** | List usernames, roles, account status, and last sign-in (not live sessions). Create accounts, reset passwords, or remove accounts. Airflow hashes user passwords. For a new or reset password, select **Save an encrypted copy** if you want **Show password** in the user’s row. It reveals only the last copy saved by the Manager. The Manager can also reveal or rotate its own `unianalytics_service` credential. |
| **Databases** | See database hostnames and login roles, and reveal an applied password by confirming the master password. To rotate a password, choose its role and optionally enter a replacement; leave it blank to generate one. Airflow and the dashboard briefly restart. If the change is interrupted, stop and rerun `./start.sh` to reconcile PostgreSQL with the vault. |
| **Master password** | Enter the current password and confirm a new one. All Manager and dashboard sessions are signed out. Use the new password at the next startup. |

Password forms do not enforce a minimum or maximum length. Use strong, unique passwords. A blank database password field generates a random password; custom database passwords use letters, digits, underscores, and hyphens only.

Each **Show password** action requires the master password again and closes after 30 seconds. For an existing Airflow user with no saved copy, reset the password in the Manager and select **Save an encrypted copy**. Resetting without that option or removing the user discards the saved copy. A password changed directly in Airflow does not update the Manager’s copy. Do not reveal credentials on a shared screen.

## 4. Data storage and backups

| Location | Contents |
| --- | --- |
| `.private/vault/credentials.json` | The Argon2id master password verifier, the encrypted vault key, and encrypted database/1C credentials and opted-in Airflow password copies. `.private/` is excluded from Git and Docker builds. |
| `/dev/shm/` on the Docker host | Restricted temporary runtime credentials and keys, separated by service and removed on a normal shutdown. A Docker/host administrator can access running services. |
| `private-data` Docker volume | Uploaded CSVs in `hand_load/` and 1C exports in `json/`, mounted in the Airflow scheduler at `/opt/airflow/private-data/`. Your original CSV remains where you saved it. |
| `data-db` Docker volume | Student and employee tables. The dashboard's database role only reads. |
| `airflow-db` and `airflow-logs` Docker volumes | Airflow users and password hashes, DAG history, and task logs. |

The vault encrypts **credentials**, not PostgreSQL records, CSVs, or logs. Use encrypted host storage (including swap, if enabled) and encrypted backups before importing real data. Only [allowlisted fields](dags/unianalytics_etl/schema.py) are loaded, but UUIDs, dates of birth, and payroll data are still sensitive. Keep real files and backups out of Git. Prefer an approved data-retention policy; the manual `cleaner_dag` prunes old exports, not CSVs or database rows.

**Cold backup:** Note the `Compose project` name printed by `start.sh`. Stop the stack with `Ctrl+C` in manual mode or `./start.sh stop` in background mode. Back up `.private/vault/credentials.json` **and** the four Docker volumes for that project (`private-data`, `data-db`, `airflow-db`, `airflow-logs`) together using your encrypted backup tool. Restore the vault and matching volumes together, with the same checkout path, project name, and file ownership, then run `./start.sh`. Test restoration in an isolated environment before relying on the backup. There is no password-recovery endpoint: an old vault backup needs the master password in use when that copy was made.

## 5. Deploy on a server

1. Use a trusted Linux host with encrypted disk storage and restricted Docker access. Check out the release, then run `./start.sh background` from a terminal. This design needs an owner to unlock it after a reboot; it does not auto-unlock.
2. Leave the default loopback binds and use **SSH port forwarding** for private remote access:

   ```sh
   ssh -N -L 5000:127.0.0.1:5000 -L 8080:127.0.0.1:8080 user@server
   ```

   Open the same localhost URLs from step 1. Neither PostgreSQL nor the dashboard backend has a published port.
3. If using an HTTPS reverse proxy instead, run `./start.sh background --https-host analytics.example.org` with your actual hostname. Forward that hostname to `127.0.0.1:5000` over HTTP on the same host, preserve the `Host` header, and restrict access to your private network or access gateway. Keep Airflow on localhost; don't publish its port to the internet. One master account sees all analytics; this is not a multi-tenant deployment.

**Upgrading from the old stack:** Stop it first if it uses the same ports. This deployment creates new volumes and does not read the old `.env` or migrate old users or data automatically. Back up the old stack, then re-enter approved connections and reimport your data from the original sources.

## 6. Test and troubleshoot

```sh
python3.12 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.txt -r private_requirements.txt \
  -r docker/airflow/requirements.txt -r requirements-dev.txt
python -m pytest -q
```

For the end-to-end Docker test, run `python tests/smoke_deploy.py`. Pass `--dags-only` to stop after verifying all four Airflow jobs and export cleanup. It uses fictional data in a temporary checkout, needs free localhost ports `15000` and `18080`, and removes only its own test volumes. Tests use mocked 1C responses; validate your actual HTTPS endpoint in the Manager.

- **Ports already in use:** `./start.sh --port 5001 --airflow-port 8082`.
- **Import fails:** Open the run in Airflow and inspect the failed task. Fix the input or connection in the Manager and run again. Don't share task logs containing private information.
- **Cannot unlock:** Check that it's the most recent master password and the correct vault. If you don't need the old data, use the confirmed `./start.sh reset` workflow, not manual file deletion.
- **Service fails to start:** Check `.private/background.log` in background mode, or the terminal in manual mode. Use `docker ps -a` and `docker logs <container-name>` for service details. `./start.sh manual --no-build` reuses images; omit `--no-build` after code changes.

[MIT license](LICENSE).
