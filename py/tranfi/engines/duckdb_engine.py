"""DuckDB engine — executes tranfi pipelines via SQL transpilation."""

import json
import os
import tempfile
import math
from .._ffi import compile_to_sql, parse_dsl
from ..pipeline import PipelineResult
from ..memory_policy import memory_for_engine

try:
    import numpy as _np
    _FLOAT_TYPES = (float, _np.floating)
except ImportError:
    _FLOAT_TYPES = (float,)


def _sql_string(value):
    return str(value).replace("'", "''")


def _format_timestamp(value):
    base = value.strftime('%Y-%m-%dT%H:%M:%S')
    microsecond = getattr(value, 'microsecond', 0)
    if microsecond:
        return base + '.' + f'{microsecond:06d}'.rstrip('0') + 'Z'
    return base + 'Z'


def _format_float(value):
    numeric = float(value)
    if not math.isfinite(numeric):
        return str(numeric)
    if numeric == 0:
        return '-0' if math.copysign(1, numeric) < 0 else '0'
    sign = '-' if numeric < 0 else ''
    # repr supplies shortest roundtrip digits; only notation is changed here.
    mantissa, _, scale = repr(abs(numeric)).partition('e')
    whole, _, fraction = mantissa.partition('.')
    digits = (whole + fraction).lstrip('0')
    exponent = int(scale or 0) - len(fraction) + len(digits) - 1
    digits = digits.rstrip('0')
    if -4 <= exponent < 16:
        point = exponent + 1
        if point <= 0:
            return sign + '0.' + '0' * -point + digits
        if point >= len(digits):
            return sign + digits + '0' * (point - len(digits))
        return sign + digits[:point] + '.' + digits[point:]
    mantissa = digits[0] + ('.' + digits[1:] if len(digits) > 1 else '')
    return sign + mantissa + f'e{exponent:+03d}'


def _normalize_duckdb_dataframe(df, description):
    """Format DuckDB result columns like Tranfi's CSV encoder."""
    try:
        import pandas as pd
    except ImportError:
        return df

    for idx, column in enumerate(df.columns):
        duck_type = ''
        if description and idx < len(description):
            duck_type = str(description[idx][1]).upper()

        if duck_type == 'BOOLEAN':
            df[column] = df[column].map(
                lambda value: '' if pd.isna(value) else ('true' if bool(value) else 'false')
            )
        elif duck_type == 'DATE':
            values = pd.to_datetime(df[column], errors='coerce')
            df[column] = values.map(
                lambda value: '' if pd.isna(value) else value.strftime('%Y-%m-%d')
            )
        elif duck_type.startswith('TIMESTAMP'):
            values = pd.to_datetime(df[column], errors='coerce', utc=True)
            df[column] = values.map(
                lambda value: '' if pd.isna(value) else _format_timestamp(value)
            )
    return df


def _csv_escape(text):
    if any(ch in text for ch in ',\"\r\n'):
        return '"' + text.replace('"', '""') + '"'
    return text


def _dataframe_to_tranfi_csv(df):
    """Serialize DuckDB results with Tranfi CSV null/boolean/date formatting."""
    try:
        import pandas as pd
    except ImportError:
        pd = None

    def field(value):
        if value is None:
            return ''
        if pd is not None and pd.isna(value):
            return ''
        if isinstance(value, _FLOAT_TYPES):
            return _csv_escape(_format_float(value))
        return _csv_escape(str(value))

    lines = [','.join(_csv_escape(str(column)) for column in df.columns)]
    for row in df.itertuples(index=False, name=None):
        lines.append(','.join(field(value) for value in row))
    return '\n'.join(lines) + '\n'


class DuckDBEngine:
    """Execute tranfi pipelines using DuckDB."""

    def run(self, dsl, *, input=None, input_file=None, memory=None, spill_dir=None):
        try:
            import duckdb
        except ImportError:
            raise ImportError(
                "DuckDB engine requires the 'duckdb' package. "
                "Install it with: pip install tranfi[duckdb]"
            )

        sql = compile_to_sql(dsl)
        decoder = json.loads(parse_dsl(dsl))['steps'][0]
        text = decoder['op'] == 'codec.csv.decode' and decoder.get('args', {}).get('infer') is False
        csv_options = 'header=true, all_varchar=true' if text else 'header=true'
        conn = duckdb.connect(':memory:')

        tmp_path = None
        try:
            memory_limit = memory_for_engine(memory)
            if memory_limit:
                conn.execute(f"SET memory_limit = '{_sql_string(memory_limit)}'")
            if spill_dir:
                conn.execute(f"SET temp_directory = '{_sql_string(spill_dir)}'")

            # Casts must run after CSV decoding: pushing TRY_CAST into the
            # reader can turn on_error=null into a fatal conversion error.
            # Older DuckDB versions have neither this optimizer nor its catalog.
            has_catalog = conn.execute(
                "SELECT count(*) FROM duckdb_functions() "
                "WHERE function_name = 'duckdb_optimizers'"
            ).fetchone()[0]
            if has_catalog and conn.execute(
                "SELECT count(*) FROM duckdb_optimizers() WHERE name = 'type_pushdown'"
            ).fetchone()[0]:
                conn.execute("SET disabled_optimizers = 'type_pushdown'")

            if input_file:
                source = input_file
            elif input is not None:
                fd, tmp_path = tempfile.mkstemp(suffix='.csv')
                with os.fdopen(fd, 'wb') as stream:
                    stream.write(input)
                source = tmp_path
            else:
                raise ValueError("Either input or input_file must be provided")

            # The relation name may also occur in column names or string literals.
            conn.execute(
                "CREATE TEMP VIEW input_data AS SELECT * FROM "
                f"read_csv('{_sql_string(source)}', auto_detect=true, {csv_options})"
            )
            result = conn.execute(sql)
            description = result.description
            df = _normalize_duckdb_dataframe(result.fetchdf(), description)
            output = _dataframe_to_tranfi_csv(df).encode('utf-8')
        finally:
            conn.close()
            if tmp_path and os.path.exists(tmp_path):
                os.unlink(tmp_path)

        return PipelineResult(output=output, errors=b'', stats=b'', samples=b'')
