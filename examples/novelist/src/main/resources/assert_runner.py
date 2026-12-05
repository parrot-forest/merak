"""Restricted story assertions, not a general Python execution sandbox."""
import ast
import json
import sys


def validate(source):
    if not isinstance(source, str) or not source.strip() or len(source) > 4096:
        raise ValueError("assert source limit")
    tree = ast.parse(source, mode="exec")
    if not 1 <= len(tree.body) <= 20 or not all(isinstance(node, ast.Assert) for node in tree.body):
        raise ValueError("only assert statements are allowed")
    allowed = (ast.Module, ast.Assert, ast.Compare, ast.BoolOp, ast.UnaryOp, ast.Subscript,
               ast.Name, ast.Load, ast.Constant, ast.List, ast.Tuple, ast.Call,
               ast.Eq, ast.NotEq, ast.Lt, ast.LtE, ast.Gt, ast.GtE, ast.In, ast.NotIn,
               ast.Is, ast.IsNot, ast.And, ast.Or, ast.Not, ast.USub, ast.UAdd)
    nodes = list(ast.walk(tree))
    if len(nodes) > 400:
        raise ValueError("AST node limit")
    for node in nodes:
        if not isinstance(node, allowed):
            raise ValueError("unsupported syntax: " + type(node).__name__)
        if isinstance(node, ast.Name) and node.id not in ("story", "len"):
            raise ValueError("unknown name")
        if isinstance(node, ast.Call) and (not isinstance(node.func, ast.Name) or node.func.id != "len" or len(node.args) != 1 or node.keywords):
            raise ValueError("only len(value) is allowed")
        if isinstance(node, ast.Constant) and (not isinstance(node.value, (str, int, float, bool, type(None))) or isinstance(node.value, str) and len(node.value) > 4096 or isinstance(node.value, (int, float)) and abs(node.value) > 1_000_000_000):
            raise ValueError("constant limit")
    return tree


def main():
    document = json.loads(sys.stdin.buffer.read(524289))
    tree = validate(document["code"])
    completed = 0
    for statement in tree.body:
        exec(compile(ast.Module(body=[statement], type_ignores=[]), "story-assertions", "exec"), {"__builtins__": {}, "len": len, "story": document["story"]})
        completed += 1
    return {"passed": True, "assertions": completed}


if __name__ == "__main__":
    try:
        result = main()
    except Exception as error:
        result = {"passed": False, "error": type(error).__name__, "detail": str(error)[:180]}
    print(json.dumps(result, ensure_ascii=False))
