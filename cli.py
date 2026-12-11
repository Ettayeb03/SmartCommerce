import argparse
import getpass
import json
from pathlib import Path
from urllib.parse import quote

from config.database import DatabaseConfigurationError, create_schema


def main():
    parser = argparse.ArgumentParser(description="Administration locale de SmartCommerce")
    commands = parser.add_subparsers(dest="action", required=True)
    commands.add_parser("init")
    database = commands.add_parser("configure-db", help="Vérifier et enregistrer la connexion PostgreSQL locale")
    database.add_argument("--db-user", default="smartcommerce")
    database.add_argument("--database", default="smartcommerce")
    database.add_argument("--port", type=int, default=5432)
    user = commands.add_parser("user")
    user.add_argument("username")
    user.add_argument("email")
    user.add_argument("--role", choices=("admin", "analyst"), default="admin")
    demo = commands.add_parser("demo")
    demo.add_argument("--days", type=int, default=135)
    batch = commands.add_parser("import")
    batch.add_argument("path", type=Path)
    batch.add_argument("--origin", choices=("import", "uci"), default="import")
    commands.add_parser("publish")
    commands.add_parser("segment")
    rec = commands.add_parser("recommend")
    rec.add_argument("--top", type=int, choices=(5, 10), default=10)
    forecast = commands.add_parser("forecast")
    forecast.add_argument("level", choices=("product_id", "category_id"))
    forecast.add_argument("key")
    forecast.add_argument("--days", type=int, choices=(7, 30), default=30)
    sim = commands.add_parser("simulate")
    sim.add_argument("--count", type=int, default=25)
    sim.add_argument("--interval", type=float, default=1.0)
    stream = commands.add_parser("stream")
    stream.add_argument("--available", action="store_true")
    graph = commands.add_parser("graph")
    graph.add_argument("--prepare-only", action="store_true")
    bench = commands.add_parser("benchmark")
    bench.add_argument("path", type=Path)
    bench.add_argument("--repeats", type=int, default=3)
    args = parser.parse_args()
    if args.action == "configure-db":
        from dotenv import set_key
        from psycopg import Error
        from config.settings import ROOT

        password = getpass.getpass(f"Mot de passe PostgreSQL de {args.db_user} : ")
        if not password or password in {"CHANGE_ME", "<mot-de-passe>"}:
            parser.exit(1, "Saisissez le mot de passe PostgreSQL du rôle choisi.\n")
        url = (f"postgresql://{quote(args.db_user, safe='')}:{quote(password, safe='')}"
               f"@127.0.0.1:{args.port}/{quote(args.database, safe='')}")
        try:
            create_schema(url)
        except Error:
            parser.exit(1, "Connexion ou initialisation PostgreSQL refusée. "
                        "Vérifiez le mot de passe, l’existence de la base et les droits du rôle.\n")
        set_key(ROOT / ".env", "DATABASE_URL", url)
        print("Connexion PostgreSQL vérifiée. Configuration enregistrée dans .env.")
        return
    try:
        create_schema()
    except DatabaseConfigurationError as error:
        parser.exit(1, f"{error}\n")
    result = None
    if args.action == "user":
        from services.auth_service import add_user
        password = getpass.getpass("Mot de passe (12 caractères ou plus) : ")
        if password != getpass.getpass("Confirmez le mot de passe : "):
            parser.error("Les mots de passe diffèrent.")
        add_user(args.username, args.email, password, args.role)
    elif args.action in ("import", "demo"):
        from pipelines.ingestion import ingest
        from scripts.demo_data import demo_csv
        result = ingest(demo_csv(args.days), "simulation") if args.action == "demo" else ingest(args.path, args.origin)
    elif args.action == "publish":
        from pipelines.dataframe_processing import publish
        result = publish()
    elif args.action == "segment":
        from machine_learning.segmentation import train
        result = train()
    elif args.action == "recommend":
        from machine_learning.recommendation import train
        result = train(args.top)
    elif args.action == "forecast":
        from machine_learning.demand_forecasting import train
        result = train(args.level, args.key, args.days)
    elif args.action == "simulate":
        from streaming.simulator import simulate
        result = simulate(args.count, args.interval)
    elif args.action == "stream":
        from streaming.stream_processor import start
        query = start(args.available)
        try:
            query.awaitTermination()
        except KeyboardInterrupt:
            query.stop()
        result = query.lastProgress
    elif args.action == "graph":
        from services.graph_service import run_graph
        result = run_graph(args.prepare_only)
    elif args.action == "benchmark":
        from pipelines.benchmark import benchmark
        result = benchmark(args.path, args.repeats)
    if result is not None:
        print(json.dumps(result, default=str, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
