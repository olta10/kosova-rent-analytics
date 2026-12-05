"""Komandat e projektit:  python -m rentks.cli <komanda>

  setup-env       krijon .env me sekrete të rastësishme (vetëm herën e parë)
  init-db         krijon tabelat, qytetet dhe administratorin nga .env
  create-user     krijon përdorues (admin | analyst | viewer)
  generate-data   gjeneron CSV sintetik në data/raw
  etl             ekzekuton Spark batch ETL
  train           trajnon modelet ML
  benchmark       mat performancën (indekse, cache, ETL)
"""

from __future__ import annotations

import argparse
import getpass
import secrets
import sys
from pathlib import Path

ENV_TEMPLATE = """# Gjeneruar nga: python -m rentks.cli setup-env  -- MOS E PUBLIKO KËTË SKEDAR
JWT_SECRET={jwt}
ADMIN_USERNAME=admin
ADMIN_PASSWORD={admin}
POSTGRES_PASSWORD={pg}
# Lokalisht (pa Docker) përdoret SQLite. Docker Compose e mbishkruan me PostgreSQL.
DATABASE_URL=sqlite:///data/rentks.db
KAFKA_BOOTSTRAP=localhost:29092
API_BASE_URL=http://localhost:8000
"""


def setup_env(_: argparse.Namespace) -> None:
    path = Path(".env")
    if path.exists():
        print(".env ekziston tashmë - nuk u ndryshua.")
        return
    admin_pw = secrets.token_urlsafe(12)
    path.write_text(
        ENV_TEMPLATE.format(jwt=secrets.token_urlsafe(48), admin=admin_pw, pg=secrets.token_urlsafe(18)),
        encoding="utf-8",
    )
    print(f"U krijua .env\n  përdoruesi: admin\n  fjalëkalimi: {admin_pw}\n(ruaje; gjendet edhe te .env)")


def init_db_cmd(_: argparse.Namespace) -> None:
    import os

    from rentks.db import init_db, session_scope
    from rentks.models import User
    from rentks.security import hash_password

    init_db()
    username, password = os.getenv("ADMIN_USERNAME", "admin"), os.getenv("ADMIN_PASSWORD")
    with session_scope() as s:
        if password and s.query(User).filter_by(username=username).first() is None:
            s.add(User(username=username, password_hash=hash_password(password), role="admin"))
            print(f"U krijua administratori '{username}'.")
    print("Baza e të dhënave është gati.")


def create_user(args: argparse.Namespace) -> None:
    from rentks.db import init_db, session_scope
    from rentks.models import User
    from rentks.security import hash_password

    init_db()
    password = args.password or getpass.getpass("Fjalëkalimi (min. 10 karaktere): ")
    if len(password) < 10:
        sys.exit("Fjalëkalimi duhet të ketë të paktën 10 karaktere.")
    with session_scope() as s:
        if s.query(User).filter_by(username=args.username).first():
            sys.exit("Përdoruesi ekziston.")
        s.add(User(username=args.username, password_hash=hash_password(password), role=args.role))
    print(f"U krijua '{args.username}' me rolin {args.role}.")


def generate_data(args: argparse.Namespace) -> None:
    from rentks.datagen import generate, write_csv

    path = write_csv(generate(args.rows, seed=args.seed), args.out)
    print(f"U shkruan rreshtat në {path}")


def etl(args: argparse.Namespace) -> None:
    from rentks.etl.spark_batch import main as etl_main

    sys.argv = ["spark_batch"] + (["--input", args.input] if args.input else [])
    etl_main()


def train(_: argparse.Namespace) -> None:
    from rentks.ml.models import main as train_main

    train_main()


def benchmark(args: argparse.Namespace) -> None:
    from rentks.benchmark import main as bench_main

    bench_main(args.runs)


def main() -> None:
    from dotenv import load_dotenv

    load_dotenv()
    parser = argparse.ArgumentParser(prog="rentks")
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("setup-env").set_defaults(fn=setup_env)
    sub.add_parser("init-db").set_defaults(fn=init_db_cmd)
    p = sub.add_parser("create-user")
    p.add_argument("username")
    p.add_argument("--role", choices=["admin", "analyst", "viewer"], default="viewer")
    p.add_argument("--password")
    p.set_defaults(fn=create_user)
    p = sub.add_parser("generate-data")
    p.add_argument("--rows", type=int, default=20_000)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--out", default="data/raw/listings.csv")
    p.set_defaults(fn=generate_data)
    p = sub.add_parser("etl")
    p.add_argument("--input")
    p.set_defaults(fn=etl)
    sub.add_parser("train").set_defaults(fn=train)
    p = sub.add_parser("benchmark")
    p.add_argument("--runs", type=int, default=30)
    p.set_defaults(fn=benchmark)
    args = parser.parse_args()
    args.fn(args)


if __name__ == "__main__":
    main()
