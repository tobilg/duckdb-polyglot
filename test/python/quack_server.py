"""A DuckDB server process for the Quack tests: loads polyglot and serves over Quack.

Usage: quack_server.py <quack uri> <token>
Prints READY once the listener is up and serves until stdin is closed.
"""

import sys

from polyglot_testing import connect, load_polyglot


def main():
    uri, token = sys.argv[1], sys.argv[2]
    con = connect()
    # The server process is the one that loads polyglot. Its own connection keeps speaking DuckDB SQL.
    load_polyglot(con)
    con.execute("INSTALL quack")
    con.execute("LOAD quack")
    con.execute("CREATE TABLE orders AS SELECT * FROM (VALUES (3, 30.5), (1, 10.25), (2, 20.0)) AS t(id, amount)")
    con.execute(f"CALL quack_serve('{uri}', token = '{token}')")
    print("READY", flush=True)
    sys.stdin.read()
    con.close()


if __name__ == "__main__":
    main()
