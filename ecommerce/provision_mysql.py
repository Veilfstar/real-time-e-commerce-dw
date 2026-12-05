"""Create the isolated control database and dedicated CDC account."""
import os

from .warehouse import identifier


def main():
    import pymysql

    business, registry = (identifier(os.environ[name]) for name in ("MYSQL_DATABASE", "CONTROL_DATABASE"))
    if business == registry:
        raise ValueError("Control and business databases must differ")
    accounts = {role: (identifier(os.environ[f"{role}_USER"]), os.environ[f"{role}_PASSWORD"])
                for role in ("CDC", "CONTROL")}
    if not all(secret for _, secret in accounts.values()):
        raise ValueError("Empty service password")
    if len({accounts["CDC"][0], accounts["CONTROL"][0], os.environ["REPLAY_USER"], "root"}) != 4:
        raise ValueError("Use distinct dedicated service accounts")
    with pymysql.connect(host=os.getenv("MYSQL_HOST", "127.0.0.1"),
                         port=int(os.getenv("MYSQL_PORT", "3306")),
                         user="root", password=os.environ["MYSQL_ROOT_PASSWORD"],
                         autocommit=True, connect_timeout=5) as connection, connection.cursor() as cursor:
        cursor.execute(f"CREATE DATABASE IF NOT EXISTS {registry} CHARACTER SET utf8mb4 COLLATE utf8mb4_bin")
        for user, password in accounts.values():
            cursor.execute("CREATE USER IF NOT EXISTS %s@'%%' IDENTIFIED BY %s", (user, password))
        cursor.execute(f"GRANT SELECT, SHOW VIEW ON {business}.* TO %s@'%%'", (accounts["CDC"][0],))
        cursor.execute("GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO %s@'%%'", (accounts["CDC"][0],))
        cursor.execute(f"GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, ALTER, REFERENCES ON {registry}.* TO %s@'%%'",
                       (accounts["CONTROL"][0],))


if __name__ == "__main__":
    main()
