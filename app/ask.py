"""
Plain language to SQL, through the OpenAI API.

Only the question and the names of the tables and their columns are sent.
No row of any file leaves this machine.

The key is read from the OPENAI_API_KEY environment variable, or from a
.env file in the working directory or next to the package. OPENAI_MODEL
picks the model.
"""

import json
import os
import re
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Dict, List, Optional

API_URL = "https://api.openai.com/v1/chat/completions"
DEFAULT_MODEL = "gpt-5.4-mini"
TIMEOUT_SECONDS = 60

RULES = """You write SQL for a small streaming SQL engine. It supports much less than a database, so follow these rules exactly.

Allowed shape:
SELECT <columns> FROM <table> [<alias>] [JOIN | LEFT JOIN <table> [<alias>] ON <earlier>.<col> = <new>.<col>] ... [WHERE <condition>]

Rules:
- Only SELECT. No GROUP BY, ORDER BY, LIMIT, DISTINCT, HAVING, UNION, subqueries, aggregates (COUNT, SUM, AVG, MIN, MAX), window functions.
- No SELECT *. List columns. Every column, everywhere, is written with its table or alias in front: o.price, never price.
- A column may be renamed with AS. Give two output columns with the same name different names with AS.
- Only JOIN (inner) and LEFT JOIN. The ON condition is exactly one equality between two columns: the column of a table that already appears earlier in the query on the LEFT of '=', the column of the table being joined on the RIGHT.
- WHERE may use =, !=, <, >, <=, >=, AND, OR, NOT, IN (...), LIKE, NOT LIKE, IS NULL, IS NOT NULL and parentheses. Nothing else: no ILIKE, BETWEEN, CASE, functions, casts or string concatenation.
- All values in the files are text. To compare a column as a number, compare it with a number literal without quotes: o.price > 100. To compare as text, use single quotes: o.status = 'active'. Comparing two columns compares them as text.
- LIKE takes a pattern in single quotes: % is any text, _ is one character, and upper and lower case differ. NOT LIKE also keeps empty cells.
- Do not use arithmetic (+ - * /): the values are text.
- An empty cell is NULL. To find rows of one table with no match in another, use LEFT JOIN and WHERE <joined table>.<its join column> IS NULL.
- When a condition could meet a NULL, test IS NULL first: (o.qty IS NULL OR o.qty < 5).
- Column names with spaces or punctuation are written in backticks: o.`unit price`.
- Use only the tables and columns listed below, spelled exactly as given.

Answer with the SQL only: no explanation, no code fence. If the request cannot be expressed under these rules, answer with one line starting with CANNOT: followed by a short reason and what would work instead."""


class AskError(RuntimeError):
    """The question could not be turned into SQL; the message says why."""


def _load_env_file() -> None:
    """Read KEY=value lines from .env into the environment, without overriding it."""
    for folder in (Path.cwd(), Path(__file__).resolve().parents[1]):
        env_file = folder / ".env"
        if not env_file.is_file():
            continue
        for line in env_file.read_text(encoding="utf-8", errors="replace").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            name, value = line.split("=", 1)
            os.environ.setdefault(name.strip(), value.strip().strip('"').strip("'"))


def settings() -> Dict[str, Any]:
    _load_env_file()
    return {
        "configured": bool(os.environ.get("OPENAI_API_KEY")),
        "model": os.environ.get("OPENAI_MODEL") or DEFAULT_MODEL,
    }


def _schema(tables: List[Dict[str, Any]]) -> str:
    lines = []
    for table in tables:
        columns = ", ".join(table["columns"])
        lines.append(f"- {table['name']}: {columns}")
    return "\n".join(lines)


def _complete(messages: List[Dict[str, str]]) -> str:
    config = settings()
    if not config["configured"]:
        raise AskError("No OpenAI key is set. Put OPENAI_API_KEY=... in a .env file next to the app and restart it.")
    request = urllib.request.Request(
        API_URL,
        data=json.dumps({"model": config["model"], "messages": messages}).encode("utf-8"),
        headers={
            "Authorization": f"Bearer {os.environ['OPENAI_API_KEY']}",
            "Content-Type": "application/json",
        },
    )
    try:
        with urllib.request.urlopen(request, timeout=TIMEOUT_SECONDS) as response:
            payload = json.load(response)
    except urllib.error.HTTPError as error:
        try:
            detail = json.load(error).get("error", {}).get("message", "")
        except ValueError:
            detail = ""
        if error.code == 401:
            raise AskError("OpenAI refused the key. Check OPENAI_API_KEY in the .env file.") from None
        if error.code == 429:
            raise AskError(f"OpenAI is rate-limiting or the account is out of credit. {detail}".strip()) from None
        raise AskError(f"OpenAI answered with an error ({error.code}). {detail}".strip()) from None
    except (urllib.error.URLError, TimeoutError, OSError) as error:
        raise AskError(f"Could not reach OpenAI: {getattr(error, 'reason', error)}") from None
    try:
        return payload["choices"][0]["message"]["content"] or ""
    except (KeyError, IndexError, TypeError):
        raise AskError("OpenAI returned an answer in an unexpected form.") from None


def _extract(answer: str) -> str:
    text = answer.strip()
    fenced = re.search(r"```(?:sql)?\s*(.*?)```", text, re.S | re.I)
    if fenced:
        text = fenced.group(1).strip()
    refusal = re.match(r"(?:--\s*)?CANNOT:\s*(.*)", text, re.S | re.I)
    if refusal:
        raise AskError(refusal.group(1).strip() or "This cannot be written in the engine's SQL.")
    return text.rstrip(";").strip()


def _layout(sql: str) -> str:
    """The same query on several lines, for reading."""
    try:
        import sqlglot
        return sqlglot.parse_one(sql, dialect="mysql").sql(dialect="mysql", pretty=True)
    except Exception:
        return sql


def write_sql(question: str, tables: List[Dict[str, Any]], check, attempts: int = 3) -> Dict[str, Any]:
    """
    Turn a question into SQL the engine accepts.

    `check(sql)` validates a query and raises ValueError with the reason when
    it does not pass; the reason goes back to the model for another try.
    Returns {"sql", "check", "attempts", "model"}.
    """
    messages = [
        {"role": "system", "content": RULES},
        {"role": "user", "content": f"Tables and their columns:\n{_schema(tables)}\n\nRequest: {question.strip()}"},
    ]
    problem: Optional[str] = None
    sql = ""
    for attempt in range(1, attempts + 1):
        sql = _extract(_complete(messages))
        try:
            checked = check(sql)
            laid_out = _layout(sql)
            if laid_out != sql:
                try:
                    checked, sql = check(laid_out), laid_out
                except ValueError:
                    pass  # keep the query as the model wrote it
            return {"sql": sql, "check": checked, "attempts": attempt, "model": settings()["model"]}
        except ValueError as error:
            problem = str(error)
            messages += [
                {"role": "assistant", "content": sql},
                {"role": "user", "content": f"The engine rejected that query: {problem}\n"
                                            "Write it again so that it follows the rules. SQL only."},
            ]
    return {"sql": sql, "check": None, "problem": problem, "attempts": attempts, "model": settings()["model"]}
