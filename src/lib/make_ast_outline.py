import ast
import sys


def generate_outline(filepath):
    with open(filepath, "r", encoding="utf-8", errors="ignore") as f:
        source = f.read()

    tree = ast.parse(source, filename=filepath)

    for node in tree.body:
        # 1. Top-level imports
        if isinstance(node, ast.Import):
            names = [alias.name for alias in node.names]
            print(f"Line {node.lineno}: import {', '.join(names)}")
        elif isinstance(node, ast.ImportFrom):
            names = [alias.name for alias in node.names]
            print(f"Line {node.lineno}: from {node.module} import {', '.join(names)}")

        # 2. Global variables & constants
        elif isinstance(node, ast.Assign):
            targets = [ast.unparse(t) for t in node.targets]
            print(f"Line {node.lineno}-{node.end_lineno}: GLOBAL {', '.join(targets)}")
        elif isinstance(node, ast.AnnAssign):
            target = ast.unparse(node.target)
            print(f"Line {node.lineno}-{node.end_lineno}: GLOBAL {target}")

        # 3. Top-level functions (sync and async)
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            args = [a.arg for a in node.args.args]
            prefix = "async def" if isinstance(node, ast.AsyncFunctionDef) else "def"
            print(
                f"Lines {node.lineno}-{node.end_lineno}: {prefix} {node.name}({', '.join(args)})"
            )

        # 4. Classes and their methods
        elif isinstance(node, ast.ClassDef):
            print(f"Lines {node.lineno}-{node.end_lineno}: class {node.name}:")
            for item in node.body:
                if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    m_args = [a.arg for a in item.args.args]
                    prefix = (
                        "async def" if isinstance(item, ast.AsyncFunctionDef) else "def"
                    )
                    print(
                        f"    Lines {item.lineno}-{item.end_lineno}: {prefix} {item.name}({', '.join(m_args)})"
                    )


if __name__ == "__main__":
    target_file = (
        sys.argv[1] if len(sys.argv) > 1 else "/home/billt/jboa-1/src/multiStreamRSI.py"
    )
    generate_outline(target_file)
