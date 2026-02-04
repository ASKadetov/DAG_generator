import os
import ast
from jinja2 import Template
from datetime import datetime
import py_compile
import re
import time
import shutil
import hashlib


SCRIPTS_DIR = "/opt/airflow/scripts"
TEMPLATES_DIR = "/opt/airflow/templates"
OUTPUT_DIR = "/opt/airflow/dags"
TMP_DIR = "/opt/airflow/tmp_dags"
POLL_INTERVAL = 60  # секунд
TEMPLATE_MAP = {
    ".py": "python_template.j2",
    ".sql": "sql_template.j2",
}
REQUIRED_METADATA = {"schedule_interval", "start_time"}
SQL_COMMANDS = ("select", "create", "alter", "drop", "truncate", "set", "update", "insert")

def print_and_log(text, file_path="output.txt"):
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    message = f"[{timestamp}] {text}"
    
    print(message)
    with open(file_path, "a", encoding="utf-8") as f:
        print(message, file=f)


def calc_hash(text: str) -> str:
    """Принимает текст и возвращает его хэш"""
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def get_file_hash(path: str) -> str | None:
    """Принимает путь к скрипту и возвращает хэш этого скрипта"""
    if not os.path.exists(path):
        return None

    with open(path, encoding="utf-8") as f:
        return calc_hash(f.read())


def load_template(name: str) -> Template:
    path = os.path.join(TEMPLATES_DIR, name)
    with open(path, encoding="utf-8") as f:
        return Template(f.read())


def validate_metadata(meta: dict) -> bool:
    return REQUIRED_METADATA.issubset(meta.keys())


def get_start_date(path: str) -> None:
    return datetime.fromtimestamp(os.stat(path).st_ctime)


def parse_metadata(text: str) -> dict:
    """
    Получает блок с метаданными
    и возвращает их в виде словаря
    """
    if not text:
        raise ValueError("Не передан блок с метаданными")
    
    meta = {}
    for line in text.splitlines():
        if ":" not in line:
            continue
        k, v = line.split(":", 1)
        meta[k.strip()] = v.strip()
        
    return meta


def parse_py_script(path: str):
    """Парсер для .py скрипта"""
    with open(path, encoding="utf-8") as f:
        source = f.read()

    tree = ast.parse(source)
    metadata = parse_metadata(ast.get_docstring(tree) or '')
    metadata['start_date'] = get_start_date(path)
    tasks = []
    
    for node in tree.body:
        if isinstance(node, ast.FunctionDef):
            func_code = ast.unparse(node)
            tasks.append(
                {
                    "name": node.name,
                    "code": func_code,
                }
            )
    
    return tasks, metadata


def parse_sql_scrypt(path: str):
    """Парсер для .sql скрипта"""
    with open(path, encoding="utf-8") as f:
        content = f.read()
        
    if not content.lstrip().startswith("/*"):
        raise ValueError("SQL-скрипт должен начинаться блоком с метаданными")

    start = content.find("/*")
    end = content.find("*/")
    if start == -1 or end == -1:
        raise ValueError("Некорректный блок с метаданными")

    meta_block = content[start + 2 : end]
    metadata = parse_metadata(meta_block)
    metadata['start_date'] = get_start_date(path)
    body = content[end + 2 :]

    tasks = []
    pos = 0
    length = len(body)
    
    # Паттерн для нахождения ключевого слова (select, drop и тд.)
    regex = re.compile(
        r"\b(" + "|".join(SQL_COMMANDS) + r")\b",
        re.IGNORECASE,
    )

    # Последовательно проходимся по скрипту и находим все команды
    while pos < length:
        match = regex.search(body, pos)
        if not match:
            break

        start = match.start()
        end = body.find(";", start)

        if end == -1:
            raise ValueError("Отсутствует ';' в SQL-команде")

        task = body[start : end + 1]
        tasks.append(task)

        pos = end + 1

    return tasks, metadata


def write_dag_safety(dag_filename: str, rendered: str, final_path):
    """
    Сохраняет DAG во временную директорию.
    Если файл компилируется, то переносит его в dag.
    Если нет - удаляет.
    """
    tmp_path = os.path.join(TMP_DIR, dag_filename)

    try:
        with open(tmp_path, "w", encoding="utf-8") as f:
            f.write(rendered)
        
        py_compile.compile(tmp_path, doraise=True)
        
        shutil.move(tmp_path, final_path)
        print_and_log(f"✅ DAG сгенерирован: {final_path}")

    except Exception as e:
        if os.path.exists(tmp_path):
            os.remove(tmp_path)

        print_and_log(f"❌ Ошибка при генерации {dag_filename}: {e}")


def generate_dag(script_name: str, tasks: list, metadata: dict, ext: str):
    if not validate_metadata(metadata):
        print_and_log(f"Не указаны требуемые метаданные в {script_name}")
        return

    dag_id=f"generated_{ext[1:]}_{os.path.splitext(script_name)[0]}"
    start_date=metadata['start_date']
    schedule_interval=metadata["schedule_interval"]
    order = metadata.get('order')
    template = load_template(TEMPLATE_MAP[ext])
    
    rendered = template.render(
        dag_id=f"generated_{ext[1:]}_{os.path.splitext(script_name)[0]}",
        start_date=start_date,
        schedule_interval=schedule_interval,
        tasks=tasks,
        order=order
    )

    dag_filename = f"{dag_id}.py"
    final_path = os.path.join(OUTPUT_DIR, dag_filename)
    
    new_hash = calc_hash(rendered)
    old_hash = get_file_hash(final_path)

    if old_hash == new_hash:
        print_and_log(f"⏭ DAG без изменений: {dag_filename}")
        return
    
    write_dag_safety(dag_filename, rendered, final_path)


def sync_once():
    for fname in os.listdir(SCRIPTS_DIR):
        path = os.path.join(SCRIPTS_DIR, fname)
        ext = os.path.splitext(fname)[1]

        try:
            if ext == ".py":
                tasks, meta = parse_py_script(path)
                if tasks:
                    generate_dag(fname, tasks, meta, ext)

            elif ext == ".sql":
                tasks, meta = parse_sql_scrypt(path)
                if tasks:
                    generate_dag(fname, tasks, meta, ext)

        except Exception as e:
            print_and_log(f"❌ Ошибка при создании DAG из файла {fname}: {e}")


if __name__ == "__main__":
    print_and_log("🚀 DAG generator started")
    while True:
        sync_once()
        time.sleep(POLL_INTERVAL)