import ast
import re
from decimal import Decimal, InvalidOperation
from typing import Any


_ARGUMENT_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")
_MAX_EXPRESSION_LENGTH = 512
_MAX_ARGUMENTS = 20
_MAX_NODES = 64
_MAX_ADJUSTED_EXPONENT = 300


def _is_supported_number(value: Decimal) -> bool:
    return value.is_finite() and abs(value.adjusted()) <= _MAX_ADJUSTED_EXPONENT


def validate_arguments(arguments: list[str]) -> list[str]:
    if len(arguments) > _MAX_ARGUMENTS:
        raise ValueError(f"At most {_MAX_ARGUMENTS} required arguments are allowed.")
    if len(set(arguments)) != len(arguments):
        raise ValueError("Required arguments must be unique.")
    if any(not _ARGUMENT_NAME.fullmatch(argument) for argument in arguments):
        raise ValueError("Arguments must be simple field names, such as amount.")
    return arguments


def _parse_expression(expression: str, arguments: set[str]) -> ast.Expression:
    if not expression.strip():
        raise ValueError("Enter a calculation formula.")
    if len(expression) > _MAX_EXPRESSION_LENGTH:
        raise ValueError("The formula is too long.")

    try:
        tree = ast.parse(expression, mode="eval")
    except SyntaxError as exc:
        raise ValueError("Enter a valid arithmetic expression.") from exc

    nodes_seen = 0

    def check(node: ast.AST) -> None:
        nonlocal nodes_seen
        nodes_seen += 1
        if nodes_seen > _MAX_NODES:
            raise ValueError("The formula is too complex.")

        if isinstance(node, ast.Expression):
            check(node.body)
        elif isinstance(node, ast.Constant):
            if isinstance(node.value, bool) or not isinstance(node.value, (int, float)):
                raise ValueError("Only numeric constants are allowed.")
            if not _is_supported_number(Decimal(str(node.value))):
                raise ValueError("Numeric constants must be finite and within the supported range.")
        elif isinstance(node, ast.Name):
            if node.id not in arguments:
                raise ValueError(f"Add '{node.id}' to the required arguments.")
        elif isinstance(node, ast.BinOp) and isinstance(
            node.op, (ast.Add, ast.Sub, ast.Mult, ast.Div, ast.FloorDiv, ast.Mod, ast.Pow)
        ):
            check(node.left)
            check(node.right)
        elif isinstance(node, ast.UnaryOp) and isinstance(node.op, (ast.UAdd, ast.USub)):
            check(node.operand)
        else:
            raise ValueError(
                "Use numbers, required field names, parentheses, and arithmetic operators only."
            )

    check(tree)
    return tree


def validate_formula(expression: str, arguments: list[str]) -> None:
    validate_arguments(arguments)
    _parse_expression(expression, set(arguments))


def evaluate_formula(expression: str, arguments: list[str], payload: dict[str, Any]) -> Decimal:
    validate_arguments(arguments)
    tree = _parse_expression(expression, set(arguments))
    missing = [argument for argument in arguments if argument not in payload]
    if missing:
        raise ValueError(f"Payload is missing required fields: {', '.join(missing)}.")

    values: dict[str, Decimal] = {}
    for argument in arguments:
        value = payload[argument]
        if isinstance(value, bool) or not isinstance(value, (int, float, str)):
            raise ValueError(f"Payload field '{argument}' must be numeric.")
        if isinstance(value, str) and len(value) > 128:
            raise ValueError(f"Payload field '{argument}' is too long to calculate.")
        try:
            number = Decimal(str(value))
        except InvalidOperation as exc:
            raise ValueError(f"Payload field '{argument}' must be numeric.") from exc
        if not _is_supported_number(number):
            raise ValueError(
                f"Payload field '{argument}' must be finite and within the supported range."
            )
        values[argument] = number

    def calculate(node: ast.AST) -> Decimal:
        if isinstance(node, ast.Expression):
            return calculate(node.body)
        if isinstance(node, ast.Constant):
            return Decimal(str(node.value))
        if isinstance(node, ast.Name):
            return values[node.id]
        if isinstance(node, ast.UnaryOp):
            value = calculate(node.operand)
            return value if isinstance(node.op, ast.UAdd) else -value
        if isinstance(node, ast.BinOp):
            left = calculate(node.left)
            right = calculate(node.right)
            if isinstance(node.op, ast.Add):
                result = left + right
            elif isinstance(node.op, ast.Sub):
                result = left - right
            elif isinstance(node.op, ast.Mult):
                result = left * right
            elif isinstance(node.op, ast.Div):
                result = left / right
            elif isinstance(node.op, ast.FloorDiv):
                result = left // right
            elif isinstance(node.op, ast.Mod):
                result = left % right
            elif isinstance(node.op, ast.Pow):
                if right != right.to_integral_value() or abs(right) > 100:
                    raise ValueError("Formula exponents must be whole numbers from -100 to 100.")
                result = left**int(right)
            else:
                raise ValueError("Unsupported arithmetic operator.")
            if (
                not _is_supported_number(result)
                or len(result.as_tuple().digits) > 1000
            ):
                raise ValueError("The formula result is outside the supported range.")
            return result
        raise ValueError("Unsupported formula expression.")

    try:
        return calculate(tree)
    except (ArithmeticError, InvalidOperation) as exc:
        raise ValueError("The formula could not be calculated with these values.") from exc
