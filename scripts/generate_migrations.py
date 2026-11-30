#!/usr/bin/env python3
"""
generate_migrations.py 

Reads a list of Snowflake object names (one per line) and creates ONE versioned
schemachange file in the Migration folder that holds the DDL of all objects, in
list order (put tables before the views that use them). The database name is
replaced by {{ DATABASE }}. Lines that were processed are removed from the list;
lines that failed stay in the list with a "# FAILED:" comment.

List file format (requests/objects.txt):
    # comment lines and blank lines are ignored
    DEMO_DEV.APP.CUSTOMERS
    DEMO_DEV.APP.CUSTOMER_ORDERS
    DEMO_DEV.APP.SALES_DT | DYNAMIC_TABLE          # optional "| TYPE"
    DEMO_DEV.APP.MY_PROC(VARCHAR, NUMBER)          # functions/procedures need arg types

Usage (run from the repository root):
    python scripts/generate_migrations.py --list-file requests/objects.txt \
        --migrations-dir Migration --timezone Asia/Kolkata --connection snowflake

File name: V<version>__deployment<YYYYMMDD>.sql (for example V1.0.6__deployment20261124.sql).
The version continues from the highest V<version>__ file found anywhere in the repo.
Requires snowflake-connector-python.
"""
import argparse
import datetime
import os
import re
import sys
from zoneinfo import ZoneInfo

# Object types tried (in this order) when no "| TYPE" is given.
TYPES = ["DYNAMIC_TABLE", "ICEBERG_TABLE", "EVENT_TABLE", "VIEW", "TABLE",
         "STREAM", "TASK", "SEQUENCE", "PIPE", "FILE_FORMAT"]
ROUTINE_TYPES = ["FUNCTION", "PROCEDURE"]   # used when the name has a (signature)
# Objects that hold data or state: CREATE OR REPLACE would wipe them, so the
# generated script uses CREATE ... IF NOT EXISTS instead.
STATEFUL = {"TABLE", "DYNAMIC_TABLE", "ICEBERG_TABLE", "EVENT_TABLE", "SEQUENCE", "STREAM"}

VERSION_RE = re.compile(r"^V(\d+(?:\.\d+)*)__", re.I)
STATEFUL_CREATE_RE = re.compile(
    r"^\s*create\s+or\s+replace\s+"
    r"((?:(?:transient|temporary|temp|volatile|local|global|hybrid|dynamic|iceberg|event|external)\s+)*"
    r"(?:table|sequence|stream))\s+(?!if\s+not\s+exists)", re.I)


# ----------------------------------------------------------------- names
def split_name(full):
    """'DB.SCHEMA.OBJ' or 'DB.SCHEMA.FUNC(VARCHAR)' -> ([db, schema, obj], signature)."""
    sig, in_q = "", False
    for i, ch in enumerate(full):
        if ch == '"':
            in_q = not in_q
        elif ch == "(" and not in_q:
            sig, full = full[i:].strip(), full[:i]
            break
    parts, cur, in_q = [], "", False
    for ch in full:
        if ch == '"':
            in_q = not in_q
            cur += ch
        elif ch == "." and not in_q:
            parts.append(cur.strip())
            cur = ""
        else:
            cur += ch
    parts.append(cur.strip())
    if len(parts) != 3 or not all(parts):
        raise ValueError("Object name must be fully qualified: DATABASE.SCHEMA.OBJECT")
    return parts, sig


# ----------------------------------------------------------------- versions
def _key(v):
    return v + [0] * (6 - len(v))


def next_version(file_names, bump="patch"):
    """Highest V<version>__ among the file names, increased by one (default 1.0.0)."""
    best = None
    for name in file_names:
        m = VERSION_RE.match(os.path.basename(name.replace("\\", "/")))
        if m:
            v = [int(x) for x in m.group(1).split(".")]
            if best is None or _key(v) > _key(best):
                best = v
    if best is None:
        return "1.0.0"
    v = (best + [0, 0, 0])[:max(3, len(best))]
    if bump == "major":
        v = [v[0] + 1, 0, 0]
    elif bump == "minor":
        v = [v[0], v[1] + 1, 0]
    else:
        v[2] += 1
    return ".".join(str(x) for x in v)


# ----------------------------------------------------------------- DDL
def fetch_ddl(cur, fq_name, obj_type=None):
    candidates = [obj_type.upper()] if obj_type else (ROUTINE_TYPES if "(" in fq_name else TYPES)
    errors = []
    for t in candidates:
        try:
            cur.execute("SELECT GET_DDL(%s, %s, TRUE)", (t, fq_name))
            return t, cur.fetchone()[0]
        except Exception as exc:  # wrong type or no access: try the next one
            errors.append("%s: %s" % (t, str(exc).splitlines()[0]))
    raise RuntimeError("Could not get DDL for %s. %s" % (fq_name, " | ".join(errors)))


def build_body(ddl, obj_type, database, var="DATABASE"):
    """Safe DDL for one object: stateful objects get IF NOT EXISTS, database -> {{ DATABASE }}."""
    ddl = ddl.strip()
    if obj_type in STATEFUL:
        ddl = STATEFUL_CREATE_RE.sub(lambda m: "CREATE " + m.group(1).upper() + " IF NOT EXISTS ", ddl, count=1)
    if database.startswith('"'):
        pat = re.compile(r"(?<![\w$.])" + re.escape(database) + r"(?=\s*\.)")
    else:
        pat = re.compile(r'(?<![\w$.])"?' + re.escape(database) + r'"?(?=\s*\.)', re.I)
    body, count = pat.subn("{{ %s }}" % var, ddl)
    body = body.rstrip()
    if not body.endswith(";"):
        body += "\n;"          # own line, in case the DDL ends with a -- comment
    return body, count


def ddl_warnings(ddl, count, database):
    warnings = []
    if count == 0:
        warnings.append("Database name %s was not found in the DDL; check that the script is portable." % database)
    if any(tok in ddl for tok in ("{{", "{%", "{#")):
        warnings.append("The DDL contains Jinja markers ({{, {% or {#); schemachange will try to render them.")
    return warnings


# ----------------------------------------------------------------- generation
def repo_files(root):
    out = []
    for d, dirs, files in os.walk(root):
        dirs[:] = [x for x in dirs if x not in (".git", "node_modules")]
        out += [os.path.join(d, f) for f in files]
    return out


def process(cur, lines, repo_root, migrations_dir, bump="patch", var="DATABASE", add_schema=True,
            name_prefix="deployment", date_str=None):
    """One versioned file for all objects in the list (in list order).
    Returns (created_files [0 or 1], failed [(name, reason)], lines_to_keep)."""
    date_str = date_str or datetime.datetime.utcnow().strftime("%Y%m%d")
    known = repo_files(repo_root)
    sections, schemas, failed, kept, seen = [], [], [], [], set()
    ref = "{{ %s }}" % var
    for raw in lines:
        s = raw.strip()
        if s.startswith("# FAILED:"):
            continue                      # old failure note; written again below if it fails again
        if not s or s.startswith("#"):
            kept.append(raw)
            continue
        name, _, typ = s.partition("|")
        name = name.split("#")[0].strip()
        typ = typ.split("#")[0].strip() or None
        key = (name.upper(), (typ or "").upper())
        if key in seen:
            print("Skipping duplicate line: " + name)
            continue
        seen.add(key)
        try:
            parts, _sig = split_name(name)
            obj_type, ddl = fetch_ddl(cur, name, typ)
            body, count = build_body(ddl, obj_type, parts[0], var)
            sections.append((name, obj_type, body))
            if parts[1] not in schemas:
                schemas.append(parts[1])
            print("OK      %s (%s)  [%d database reference(s) parameterized]" % (name, obj_type, count))
            for w in ddl_warnings(ddl, count, parts[0]):
                print("WARNING %s: %s" % (name, w))
        except Exception as exc:
            text = str(exc).strip()
            reason = (" ".join(text.split())[:240]) if text else exc.__class__.__name__
            failed.append((name, reason))
            kept += ["# FAILED: " + reason, raw]
            print("FAILED  %s: %s" % (name, reason), file=sys.stderr)

    created = []
    if sections:
        version = next_version(known, bump)
        fname = "V%s__%s%s.sql" % (version, name_prefix, date_str)      # e.g. V1.0.6__deployment20261124.sql
        out = ["-- Generated by generate_migrations.py",
               "-- Generated on  : %s" % datetime.datetime.now().strftime("%Y-%m-%d %H:%M"),
               "-- Objects (%d), in this order:" % len(sections)]
        out += ["--   %d. %s (%s)" % (i, n, t) for i, (n, t, _b) in enumerate(sections, 1)]
        out += ["-- The database name is the schemachange variable %s (passed with --vars)." % ref, ""]
        if add_schema:
            out += ["CREATE SCHEMA IF NOT EXISTS %s.%s;" % (ref, sc) for sc in schemas] + [""]
        for i, (n, t, body) in enumerate(sections, 1):
            out += ["-- %d. %s (%s)" % (i, n, t), body, ""]
        os.makedirs(migrations_dir, exist_ok=True)
        path = os.path.join(migrations_dir, fname)
        with open(path, "w", encoding="utf-8", newline="\n") as fh:
            fh.write("\n".join(out))
        created.append(path)
        print("Created %s with %d object(s)" % (fname, len(sections)))
    return created, failed, kept


def main():
    ap = argparse.ArgumentParser(description="Create one versioned migration file from a list of object names.")
    ap.add_argument("--list-file", default="requests/objects.txt")
    ap.add_argument("--migrations-dir", default="Migration")
    ap.add_argument("--repo-root", default=".")
    ap.add_argument("--bump", choices=["patch", "minor", "major"], default="patch")
    ap.add_argument("--name-prefix", default="deployment", help="Text before the date in the file name")
    ap.add_argument("--timezone", default="UTC", help="Time zone for the date in the file name, e.g. Asia/Kolkata")
    ap.add_argument("--var-name", default="DATABASE")
    ap.add_argument("--no-schema", action="store_true", help="Do not add CREATE SCHEMA IF NOT EXISTS")
    ap.add_argument("--connection", help="Connection name in connections.toml (default connection if omitted)")
    args = ap.parse_args()

    if not os.path.isfile(args.list_file):
        print("List file not found: %s (nothing to do)" % args.list_file)
        return 0
    with open(args.list_file, encoding="utf-8") as fh:
        lines = fh.read().splitlines()
    if not any(l.strip() and not l.strip().startswith("#") for l in lines):
        print("No object names in %s (nothing to do)" % args.list_file)
        return 0

    import snowflake.connector
    conn = snowflake.connector.connect(connection_name=args.connection) if args.connection else snowflake.connector.connect()
    try:
        created, failed, kept = process(
            conn.cursor(), lines, args.repo_root, args.migrations_dir, args.bump, args.var_name,
            not args.no_schema, args.name_prefix,
            datetime.datetime.now(ZoneInfo(args.timezone)).strftime("%Y%m%d"))
    finally:
        conn.close()

    with open(args.list_file, "w", encoding="utf-8", newline="\n") as fh:
        fh.write("\n".join(kept).rstrip("\n") + "\n")
    print("Created %d file(s), %d object(s) failed." % (len(created), len(failed)))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
