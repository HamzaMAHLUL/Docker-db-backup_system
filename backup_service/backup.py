import docker
import schedule
import subprocess
import datetime
import time
import os
import threading
import mysql.connector
import json
from typing import List, Optional
from dataclasses import dataclass

# Global değişkenler
scheduled_jobs = {}
client = docker.from_env()  # global docker client

@dataclass
class DbItem:
    container_name: str
    host: str
    port: int
    user: str
    password: str
    backup_format: str
    backup_enabled: bool
    backup_folder: str
    backup_interval: Optional[float] = None
    backup_times: Optional[List[str]] = None

def get_all_db_items() -> List[DbItem]:
    containers = client.containers.list(all=True)
    db_items = []

    for container in containers:
        labels = container.labels
        interval = labels.get("mybackup.backup_interval")
        times = labels.get("mybackup.backup_times")

        backup_interval = float(interval) if interval else None
        backup_times = [t.strip() for t in times.split(",")] if times else None

        db_item = DbItem(
            container_name=container.name,
            host=labels.get("mybackup.host", "localhost"),
            port=int(labels.get("mybackup.port", 3306)),
            user=labels.get("mybackup.user", "root"),
            password=labels.get("mybackup.password", ""),
            backup_format=labels.get("mybackup.backup_format", "sql").lower(),
            backup_enabled=labels.get("mybackup.enable", "false").lower() == "true",
            backup_folder=labels.get("mybackup.backup_folder", container.name),
            backup_interval=backup_interval,
            backup_times=backup_times
        )
        db_items.append(db_item)
    return db_items

def backup_mysql_database(db: DbItem) -> str:
    timestamp = datetime.datetime.now().strftime("%Y-%m-%d__%H-%M-%S")
    folder_path = os.path.join("./backups", db.backup_folder)
    os.makedirs(folder_path, exist_ok=True)

    output_file_path = None

    # SQL Dump
    if db.backup_format in ("sql", "both"):
        sql_file = os.path.join(folder_path, f"{db.container_name}_{timestamp}.sql")
        try:
            print(f"[{db.container_name}] SQL yedeği alınıyor → {sql_file}")
            subprocess.run(
                [ "docker", "exec", db.container_name,
                  "mysqldump",
                  "-h", db.host,
                  "-P", str(db.port),
                  "-u", db.user,
                  f"-p{db.password}",
                  "--all-databases"
                ],
                stdout=open(sql_file, "w", encoding="utf-8"),
                check=True
            )
            print(f"[{db.container_name}] SQL yedekleme tamamlandı.")
            output_file_path = sql_file  # SQL dosyasını döndür
        except subprocess.CalledProcessError as e:
            print(f"[{db.container_name}] SQL yedekleme hatası: {e}")

    # JSON Dump
    if db.backup_format in ("json", "both"):
        json_file = os.path.join(folder_path, f"{db.container_name}_{timestamp}.json")
        try:
            print(f"[{db.container_name}] JSON yedeği alınıyor → {json_file}")
            conn = mysql.connector.connect(
                host=db.host,
                port=db.port,
                user=db.user,
                password=db.password
            )
            cursor = conn.cursor()
            cursor.execute("SHOW DATABASES")
            databases = cursor.fetchall()

            dump_data = {}
            for (database_name,) in databases:
                if database_name in ("information_schema", "performance_schema", "mysql", "sys"):
                    continue
                dump_data[database_name] = {}
                cursor.execute(f"USE `{database_name}`")
                cursor.execute("SHOW TABLES")
                tables = cursor.fetchall()
                for (table_name,) in tables:
                    cursor.execute(f"SELECT * FROM `{table_name}`")
                    rows = cursor.fetchall()
                    columns = [desc[0] for desc in cursor.description]
                    dump_data[database_name][table_name] = [dict(zip(columns, row)) for row in rows]

            with open(json_file, "w", encoding="utf-8") as f:
                json.dump(dump_data, f, indent=2, ensure_ascii=False)

            print(f"[{db.container_name}] JSON yedekleme tamamlandı.")
            cursor.close()
            conn.close()
            output_file_path = json_file  # JSON dosyasını döndür
        except Exception as e:
            print(f"[{db.container_name}] JSON yedekleme hatası: {e}")

    return output_file_path

def update_scheduled_jobs():
    global scheduled_jobs
    current_db_items = get_all_db_items()
    current_names = {db.container_name for db in current_db_items}

    for db in current_db_items:
        if not db.backup_enabled:
            continue
        if db.container_name not in scheduled_jobs:
            scheduled_jobs[db.container_name] = []

            if db.backup_interval:
                interval_minutes = int(db.backup_interval * 60)
                job = schedule.every(interval_minutes).minutes.do(backup_mysql_database, db)
                scheduled_jobs[db.container_name].append(job)
                print(f"[Yeni] {db.container_name} → Her {interval_minutes} dakikada yedeklenecek.")

            if db.backup_times:
                for time_str in db.backup_times:
                    job = schedule.every().day.at(time_str).do(backup_mysql_database, db)
                    scheduled_jobs[db.container_name].append(job)
                    print(f"[Yeni] {db.container_name} → Her gün saat {time_str}'de yedeklenecek.")

    for name in list(scheduled_jobs.keys()):
        if name not in current_names:
            print(f"[Silindi] {name} konteyneri için görevler iptal ediliyor.")
            for job in scheduled_jobs[name]:
                schedule.cancel_job(job)
            del scheduled_jobs[name]

def docker_event_listener():
    print("[EventListener] Docker event dinleyici başlatıldı.")
    for event in client.events(decode=True):
        if event.get("Type") == "container":
            action = event.get("Action", "")
            actor = event.get("Actor", {})
            attributes = actor.get("Attributes", {})
            container_name = attributes.get("name")

            if container_name:
                if action in ("start", "create", "restart"):
                    print(f"[EventListener] Container başladı/oluşturuldu: {container_name}")
                    update_scheduled_jobs()
                elif action in ("die", "stop", "destroy"):
                    print(f"[EventListener] Container durdu/silindi: {container_name}")
                    update_scheduled_jobs()

def scheduler_loop():
    while True:
        schedule.run_pending()
        time.sleep(1)

if __name__ == "__main__":
    print("Backup servisi başlatıldı!")
    update_scheduled_jobs()
    threading.Thread(target=scheduler_loop, daemon=True).start()
    threading.Thread(target=docker_event_listener, daemon=True).start()
    while True:
        time.sleep(60)
