import json
import sys
from statistics import median

STRATEGIES = {"full": "Полная", "demand": "По требованию", "manifest": "Manifest"}
SCENARIOS = {"cold": "Холодный", "unchanged": "Без изменений", "edited": "Один файл"}


def ms(ns):
    return f"{ns / 1_000_000:.3f}".replace(".", ",")


def integer(n):
    return f"{n:,}".replace(",", " ")


def span(values, fmt=integer):
    low, high = min(values), max(values)
    return fmt(low) if low == high else f"{fmt(low)}–{fmt(high)}"


def table(headers):
    print("| " + " | ".join(headers) + " |")
    print("| " + " | ".join("---" for _ in headers) + " |")


def show(*cells):
    print("| " + " | ".join(map(str, cells)) + " |")


def render(filename):
    with open(filename, encoding="utf-8") as f:
        meta = json.loads(next(f))
        rows = [json.loads(line) for line in f]
    index = {(r["series"], r["strategy"], r["scenario"]): r for r in rows}
    keys = [(i, s, c) for i in range(1, meta["series"] + 1)
            for s in STRATEGIES for c in SCENARIOS]
    if set(keys) != set(index) or len(keys) != len(rows):
        raise ValueError("incomplete or duplicated pilot series")
    for r in rows:
        trace = r["trace"]
        if len(trace) != r["rounds"] or any(
            sum(e[k] for e in trace) != r[k]
            for k in ("up_bytes", "down_bytes", "file_bytes")
        ):
            raise ValueError(f"trace totals differ for {r['strategy']}/{r['scenario']}")
    print("## Сводка по девяти сценариям\n")
    print("Для времени приведены медиана и диапазон отдельных измерений. "
          "Столбцы трафика учитывают все HTTP-обмены, включая запрос возможностей.\n")
    table(["Стратегия", "Сценарий", "Обмены", "К→С, Б", "С→К, Б", "Из них содержимое файлов К→С, Б",
           "Медиана до готовности, мс", "Мин–макс, мс", "Проверка"])
    for s, strategy in STRATEGIES.items():
        for c, scenario in SCENARIOS.items():
            group = [index[i, s, c] for i in range(1, meta["series"] + 1)]
            times = [r["ready_ns"] for r in group if r["check"] == "PASS"]
            counts = [span([r[k] for r in group]) for k in ("rounds", "up_bytes", "down_bytes", "file_bytes")]
            show(strategy, scenario, *counts, ms(median(times)) if times else "—",
                 span(times, ms) if times else "—", f"{len(times)}/{len(group)} PASS")

    print("\n## Стоимость согласования версии\n")
    print("Каждая строка охватывает один GET возможностей на прогон manifest. "
          "Байты и длительность GET уже включены в общие показатели.\n")
    table(["Сценарий", "GET, обмены", "К→С, Б", "С→К, Б", "Медиана GET, мс",
           "Мин–макс GET, мс", "Обмены после GET"])
    for c, scenario in SCENARIOS.items():
        group = [index[i, "manifest", c] for i in range(1, meta["series"] + 1)]
        caps = []
        for r in group:
            get = [e for e in r["trace"] if e["path"] == "/v1/source-capabilities"]
            if len(get) != 1 or get[0] != r["trace"][0] or get[0]["method"] != "GET" or get[0]["status"] != 200:
                raise ValueError("unexpected capabilities trace")
            caps.extend(get)
        times = [e["elapsed_ns"] for e in caps]
        show(scenario, 1, span([e["up_bytes"] for e in caps]), span([e["down_bytes"] for e in caps]),
             ms(median(times)), span(times, ms), span([r["rounds"] - 1 for r in group]))

    print("\n## Результаты отдельных прогонов\n")
    table(["Серия", "Стратегия", "Сценарий", "Обмены", "К→С, Б", "С→К, Б",
           "До готовности, мс", "В т. ч. GET, мс", "Проверка дерева"])
    for key in keys:
        i, s, c = key
        r = index[key]
        version = ms(r["trace"][0]["elapsed_ns"]) if s == "manifest" else "—"
        show(i, STRATEGIES[s], SCENARIOS[c], r["rounds"], integer(r["up_bytes"]),
             integer(r["down_bytes"]), ms(r["ready_ns"]), version, r.get("detail", r["check"]))


if __name__ == "__main__":
    render(sys.argv[1])
