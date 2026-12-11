import os
import random
import sys

WORDS = ("orders customers invoices payments shipments products inventory "
         "accounts sessions audit events tickets flights bookings seats "
         "airports routes fares refunds coupons").split()
COLS = ("id code name status amount created_at updated_at owner_id ref "
        "price qty note kind flag score region city email phone").split()
TYPES = ("bigint", "integer", "text", "varchar(64)", "numeric(12,2)",
         "timestamptz", "boolean", "date")


def changelog(i, table, sql_rel):
    rnd = random.Random(1000 + i)
    cols = rnd.sample(COLS, 6)
    lines = [
        '<?xml version="1.0" encoding="UTF-8"?>',
        '<databaseChangeLog',
        '    xmlns="http://www.liquibase.org/xml/ns/dbchangelog"',
        '    xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"',
        '    xsi:schemaLocation="http://www.liquibase.org/xml/ns/dbchangelog',
        '      http://www.liquibase.org/xml/ns/dbchangelog/dbchangelog-4.20.xsd">',
        f'  <changeSet id="{i:04d}-create-{table}" author="dev{rnd.randint(1, 9)}">',
        f'    <createTable tableName="{table}">',
    ]
    for c in cols:
        t = rnd.choice(TYPES)
        lines.append(f'      <column name="{c}" type="{t}">')
        lines.append(f'        <constraints nullable="{str(rnd.random() < 0.5).lower()}"/>')
        lines.append('      </column>')
    lines += [
        '    </createTable>',
        f'    <createIndex indexName="ix_{table}_{cols[1]}" tableName="{table}">',
        f'      <column name="{cols[1]}"/>',
        '    </createIndex>',
        '  </changeSet>',
        f'  <changeSet id="{i:04d}-seed-{table}" author="dev{rnd.randint(1, 9)}">',
        f'    <sqlFile path="{sql_rel}" relativeToChangelogFile="true"',
        '             splitStatements="true" stripComments="false"/>',
        '    <rollback>',
        f'      <delete tableName="{table}"/>',
        '    </rollback>',
        '  </changeSet>',
        '</databaseChangeLog>',
    ]
    body = "\n".join(lines) + "\n"
    pad = []
    while len(body) + sum(len(p) for p in pad) < 2000:
        pad.append(f"<!-- note {len(pad)}: {rnd.choice(WORDS)} {rnd.randint(0, 10**6)} -->\n")
    return body.replace("</databaseChangeLog>\n", "".join(pad) + "</databaseChangeLog>\n")


def sqlfile(i, table):
    rnd = random.Random(5000 + i)
    out = [f"-- seed data for {table} ({i:04d})\n"]
    size = len(out[0])
    n = 0
    while size < 5000:
        n += 1
        line = (f"INSERT INTO {table} VALUES ({n}, '{rnd.choice(WORDS)}-{rnd.randint(0, 99999)}', "
                f"{rnd.randint(0, 10**6) / 100:.2f}, '{2026 - rnd.randint(0, 5)}-"
                f"{rnd.randint(1, 12):02d}-{rnd.randint(1, 28):02d}');\n")
        out.append(line)
        size += len(line)
    return "".join(out)


def main(root):
    os.makedirs(os.path.join(root, "db", "changes"), exist_ok=True)
    os.makedirs(os.path.join(root, "db", "sql"), exist_ok=True)
    master = ('<?xml version="1.0" encoding="UTF-8"?>\n'
              '<databaseChangeLog xmlns="http://www.liquibase.org/xml/ns/dbchangelog">\n'
              '  <includeAll path="changes/" relativeToChangelogFile="true"/>\n'
              '</databaseChangeLog>\n')
    with open(os.path.join(root, "db", "master.xml"), "w") as f:
        f.write(master)
    for i in range(1, 201):
        table = f"{WORDS[i % len(WORDS)]}_{i:03d}"
        sql_name = f"{i:04d}-seed-{table}.sql"
        with open(os.path.join(root, "db", "sql", sql_name), "w") as f:
            f.write(sqlfile(i, table))
        with open(os.path.join(root, "db", "changes", f"{i:04d}-create-{table}.xml"), "w") as f:
            f.write(changelog(i, table, f"../sql/{sql_name}"))


if __name__ == "__main__":
    main(sys.argv[1])
