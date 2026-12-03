import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def _polling_calls(path):
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    calls = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        func = node.func
        if isinstance(func, ast.Attribute) and func.attr in {"run_polling", "start_polling"}:
            calls.append((node.lineno, func.attr))
    return calls


def test_only_root_bot_owns_telegram_polling():
    paths = [ROOT / "bot.py", *sorted((ROOT / "swiggy_palace").rglob("*.py"))]
    pollers = {
        path.relative_to(ROOT).as_posix(): _polling_calls(path)
        for path in paths
        if _polling_calls(path)
    }
    assert set(pollers) == {"bot.py"}
    assert len(pollers["bot.py"]) == 1
    assert pollers["bot.py"][0][1] == "run_polling"


def test_doremon_is_importable_without_a_second_application_runner():
    source = (ROOT / "swiggy_palace" / "doremon_bot.py").read_text(encoding="utf-8")
    tree = ast.parse(source)
    names = {
        node.name for node in tree.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
    }
    assert "initialize_shared" in names
    assert "shutdown_shared" in names
    assert "main" not in names
